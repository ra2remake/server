import { gzipSync } from 'node:zlib'
import type { Peer } from './rooms.js'
import type {
  WorkerInput,
  WorkerOutput,
  RoomCommand,
  RoomOutput,
  Store,
  Delivery,
} from './room-process.js'

type Start = Extract<WorkerInput, { action: 'start' }>
const active = new Map<string, (message: RoomCommand) => void>()
const queued: WorkerInput[] = []
let dispatch: (cmd: WorkerInput) => void = (cmd) => queued.push(cmd)
let stopping = false
let pending = 0

// A terminal can deliver a stop signal to the entire process group.
// Use the usual shutdown path so the parent gets the final checkpoints.
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => dispatch({ action: 'shutdown' }))
process.on('disconnect', () => {
  stopping = true
})
const first = await new Promise<Start>((resolve) => {
  process.once('message', (cmd: Start) => {
    process.on('message', (next: WorkerInput) => dispatch(next))
    resolve(cmd)
  })
})
// Standalone installations can load a sibling or global engine. Install
// the parent's resolved package map before importing any game modules.
const registry: typeof import('@ra2remake/engine/apps/headless/packages.js') = await import(
  first.registry
)
if (first.launch.content.packages) registry.registerPackages(first.launch.content.packages)
const { readRecord } = await import('@ra2remake/engine/apps/records.js')
const { serverContent } = await import('./content.js')
const { Rooms, failure } = await import('./rooms.js')

const content = serverContent(first.launch.content)
function write(value: WorkerOutput, weight = 1) {
  if (!process.connected) return
  pending += weight
  process.send!(value, (error: Error | null) => {
    pending -= weight
    if (error || (stopping && !pending)) {
      stopping = true
      if (process.connected) process.disconnect()
    }
  })
}

// Pooled rooms share the loaded packages but never the lobby, player
// registry, simulation, observation grants or delivery buffers.
function open(start: Start) {
  const { launch } = start
  const id = launch.room.id
  let closed = false
  let deliveries: Delivery[] = []
  function post(message: RoomOutput) {
    write(
      { action: 'delivery', id, message },
      message.action === 'encoded' ? message.deliveries.length : 1,
    )
  }
  function finish() {
    if (closed) return
    closed = true
    active.delete(id)
    send({ action: 'ended' })
  }
  // One IPC copy per grant or recording. Flush before other packets so
  // a result or departure cannot overtake the final frame and recording.
  function flush() {
    if (!deliveries.length) return
    const batch = deliveries
    deliveries = []
    post({ action: 'encoded', deliveries: batch })
  }
  function send(value: RoomOutput) {
    flush()
    post(value)
  }
  const clients = new Map<number, Peer>()
  const tokens = new WeakMap<Peer, number>()
  function unavailable(): never {
    throw Error('LOBBY_ONLY')
  }
  // The parent commits all SQLite writes in IPC order. A manual save is
  // acknowledged there, after commit, to the current connection tokens only.
  const store: Store = {
    login: unavailable,
    read: unavailable,
    history: unavailable,
    search: unavailable,
    start: (...args) => send({ action: 'store', write: { method: 'start', args } }),
    // Keep compression off the socket loop and bound the IPC payload.
    // Preserve save order: only the parent can acknowledge a committed file.
    save: (room, tick, text, kind, automatic) =>
      send({
        action: 'store',
        write: {
          method: 'save',
          args: [
            room,
            tick,
            typeof text === 'string' ? gzipSync(text, { level: 2 }) : text,
            kind,
            automatic,
          ],
        },
        ...(!automatic
          ? { notify: [...clients].filter(([, p]) => p.room === room.id).map(([token]) => token) }
          : {}),
      }),
    finish: (...args) => send({ action: 'store', write: { method: 'finish', args } }),
  }
  const rooms = new Rooms(
    content,
    store,
    0,
    (room) => {
      if (room) send({ action: 'room', room })
      else {
        finish()
      }
    },
    (peers, data) => {
      if (!deliveries.length) queueMicrotask(flush)
      deliveries.push({ tokens: Array.from(peers, (peer) => tokens.get(peer)!), data })
    },
  )
  function connect({ token, ...info }: Start['peers'][number]) {
    const peer: Peer = {
      ...info,
      send(message) {
        send({ action: 'packet', token, message })
      },
    }
    clients.set(token, peer)
    tokens.set(peer, token)
    rooms.attach(peer)
  }
  // A busy tick can take longer than the room period. On Windows a named
  // pipe may yield just one pending read per event loop turn. Drain queued
  // input in bounded I/O turns before starting another CPU-heavy catch-up
  // tick. No timers, spinning or simulation time are added by these turns.
  function drain(turns: number) {
    if (closed || stopping) return
    if (turns) setImmediate(drain, turns - 1)
    else poll()
  }
  function poll() {
    if (closed || stopping) return
    // A stalled parent (e.g. a slow disk) must not create an unbounded
    // IPC queue. Resume with consecutive frames once the transport drains.
    const wait = pending > 256 ? 5 : rooms.poll()
    if (wait <= 0) setImmediate(drain, 31)
    else setTimeout(poll, wait)
  }
  function receive(cmd: RoomCommand) {
    if (closed || stopping) return
    if (cmd.action === 'close') {
      void rooms.close()
      return
    }
    if (cmd.action === 'receive' && cmd.joining) connect(cmd.joining)
    const peer = clients.get(cmd.token)
    if (!peer) return
    if (cmd.action === 'disconnect') {
      clients.delete(cmd.token)
      rooms.disconnect(peer)
      return
    }
    try {
      rooms.receive(peer, cmd.input)
    } catch (e) {
      peer.send(failure(e))
    }
    // Failed joins and voluntary departures must release the exact session
    // token. An older connection cannot consume a later user's frames.
    if (!peer.room) {
      clients.delete(cmd.token)
      rooms.disconnect(peer)
      send({ action: 'detach', token: cmd.token })
    }
  }

  try {
    for (const p of start.peers) connect(p)
    rooms.adopt(launch.room, launch.setup, launch.saved ? readRecord(launch.saved) : undefined)
    if (!closed) {
      active.set(id, receive)
      poll()
    }
  } catch (error) {
    console.error('Room launch failed', id, error)
    finish()
  } finally {
    delete launch.saved
    start.peers.length = 0
  }
}
dispatch = (cmd) => {
  if (stopping) return
  if (cmd.action === 'start') return open(cmd)
  if (cmd.action === 'shutdown') {
    for (const receive of active.values()) receive({ action: 'close' })
    stopping = true
    if (!pending && process.connected) process.disconnect()
    return
  }
  if (cmd.action === 'usage') {
    const memory = process.memoryUsage()
    write({
      action: 'usage',
      sample: {
        pid: process.pid,
        rooms: active.size,
        cpu: process.cpuUsage(),
        rss: memory.rss,
        heap: memory.heapUsed,
        time: performance.now(),
      },
    })
    return
  }
  const receive = active.get(cmd.id)
  if (receive) for (const item of cmd.items) receive(item)
}
dispatch(first)
for (const cmd of queued) dispatch(cmd)
queued.length = 0
