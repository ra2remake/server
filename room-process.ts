import { fork, type ChildProcess } from 'node:child_process'
import type { ClientMessage, Room, CreateRoom, ServerMessage } from '@ra2remake/engine/apps/network.js'
import { check } from '@ra2remake/engine/packages/contracts/data.js'
import type { ContentOptions } from './content.js'
import type { Encoded } from './socket-writer.js'
import type { Peer } from './rooms.js'
import type { Library } from './storage.js'

export type Store = Pick<Library, 'start' | 'finish' | 'login' | 'read' | 'history' | 'search'> & {
  save(...args: Parameters<Library['save']>): ReturnType<Library['save']> | void
}
type Connection = Omit<Peer, 'send' | 'sendEncoded'> & { token: number }
export interface LaunchRoom {
  content: ContentOptions
  room: Room
  setup: CreateRoom
  saved?: string
}
export type WorkerInput =
  | { action: 'start'; peers: Connection[]; launch: LaunchRoom; registry: string }
  | { action: 'batch'; id: string; items: RoomCommand[] }
  | { action: 'shutdown' }
  | { action: 'usage' }
export type RoomCommand =
  | { action: 'receive'; token: number; input: ClientMessage; joining?: Connection }
  | { action: 'disconnect'; token: number }
  | { action: 'close' }

type Write = {
  [K in 'save' | 'start' | 'finish']: { method: K; args: Parameters<Store[K]> }
}['save' | 'start' | 'finish']
export type Usage = {
  pid: number
  rooms: number
  cpu: NodeJS.CpuUsage
  rss: number
  heap: number
  time: number
}
export type Delivery = { tokens: number[]; data: Encoded }
export type WorkerOutput =
  | { action: 'usage'; sample: Usage }
  | { action: 'delivery'; id: string; message: RoomOutput }
export type RoomOutput =
  | { action: 'ended' }
  | { action: 'store'; write: Write; notify?: number[] }
  | { action: 'room'; room: Room }
  | { action: 'packet'; token: number; message: ServerMessage }
  | { action: 'encoded'; deliveries: Delivery[] }
  | { action: 'detach'; token: number }

// A physical process can host more than one room when the configured
// limit is reached. Connections and SQLite stay in the parent. Route IPC
// by room first, then by a monotonically increasing per-room token.
export class RoomProcess {
  private readonly worker: ChildProcess
  private readonly channels = new Map<string, RoomChannel>()
  private readonly samples = new Set<(sample?: Usage) => void>()
  private closing = false
  readonly done: Promise<void>
  constructor() {
    const worker = (this.worker = fork(new URL('./room-worker.js', import.meta.url), [], {
      serialization: 'advanced',
      stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    }))
    this.done = new Promise<void>((resolve) => {
      worker.once('close', () => {
        this.closing = true
        for (const done of this.samples) done()
        for (const channel of this.channels.values()) channel.finish()
        this.channels.clear()
        resolve()
      })
    })
    worker.on('error', (error) => console.error('Room worker failed', worker.pid, error))
    worker.on('message', (packet: WorkerOutput) => {
      if (packet.action === 'usage') {
        for (const done of this.samples) done(packet.sample)
        return
      }
      const channel = this.channels.get(packet.id)
      if (!channel) return
      if (packet.message.action !== 'ended') return channel.deliver(packet.message)
      this.channels.delete(packet.id)
      channel.finish()
      // Only the parent knows whether a new launch is already in transit.
      if (!this.channels.size) this.shutdown()
    })
  }
  get available() {
    return !this.closing && this.worker.connected
  }
  get size() {
    return this.channels.size
  }
  open(launch: LaunchRoom, members: Peer[], library: Store, publish: (room: Room) => void) {
    const id = launch.room.id
    check(this.available && !this.channels.has(id), 'ROOM_UNAVAILABLE')
    const channel = new RoomChannel(this.worker, id, library, publish)
    this.channels.set(id, channel)
    try {
      channel.start(launch, members)
      return channel
    } catch (error) {
      this.channels.delete(id)
      if (!this.channels.size) this.shutdown()
      throw error
    }
  }
  usage() {
    return new Promise<Usage | undefined>((resolve) => {
      if (!this.worker.connected) return resolve(undefined)
      const done = (sample?: Usage) => {
        this.samples.delete(done)
        clearTimeout(timer)
        resolve(sample)
      }
      const timer = setTimeout(done, 5000)
      this.samples.add(done)
      if (this.samples.size === 1) this.worker.send({ action: 'usage' })
    })
  }

  private shutdown() {
    this.closing = true
    if (this.worker.connected) this.worker.send({ action: 'shutdown' })
  }
  close() {
    if (!this.closing) {
      this.closing = true
      if (!this.channels.size) this.shutdown()
      for (const channel of this.channels.values()) channel.close()
    }
    return this.done
  }
}

// A new connection always gets a new token, even when its user has just
// disconnected or changed seats. One channel can end without its neighbours.
export class RoomChannel {
  private readonly peers = new Map<number, Peer>()
  private readonly tokens = new Map<Peer, number>()
  private sequence = 0
  private queue: RoomCommand[] = []
  private queued = 0
  private waiting = 0
  private inputTurns = 0
  private closing = false
  private resolve!: () => void
  readonly done = new Promise<void>((resolve) => {
    this.resolve = resolve
  })
  constructor(
    private readonly worker: ChildProcess,
    private readonly id: string,
    private readonly library: Store,
    private readonly publish: (room: Room) => void,
  ) {}
  start(launch: LaunchRoom, members: Peer[]) {
    const start: WorkerInput = {
      action: 'start',
      peers: members.map((p) => this.attach(p)),
      launch,
      registry: import.meta.resolve('@ra2remake/engine/apps/headless/packages.js'),
    }
    this.worker.send(start)
  }
  finish() {
    this.closing = true
    for (const [token, peer] of this.peers) {
      if (peer.room === this.id) peer.send({ type: 'left', reason: 'SERVER_ERROR' })
      this.detach(token)
    }
    this.resolve()
  }
  deliver(packet: Exclude<RoomOutput, { action: 'ended' }>) {
    const id = this.id
    if (packet.action === 'store') {
      this.store(packet)
      return
    }
    if (packet.action === 'room') {
      this.publish(packet.room)
      return
    }
    if (packet.action === 'encoded') {
      this.inputTurns = 0
      for (const { tokens, data } of packet.deliveries) {
        for (const token of tokens) {
          const peer = this.peers.get(token)
          if (!peer || peer.room !== id) continue
          if (peer.sendEncoded) peer.sendEncoded(data)
          else peer.send(JSON.parse(data.toString()))
        }
      }
      return
    }
    const peer = this.peers.get(packet.token)
    if (!peer || peer.room !== id) return
    if (packet.action === 'detach') this.detach(packet.token)
    else {
      if (packet.message.type === 'left') this.detach(packet.token)
      peer.send(packet.message)
    }
  }
  // Ordinary inputs leave on the current I/O turn. One selection can
  // span hundreds of reads on Windows. After 16 separate writes between
  // frame deliveries, coalesce the rest briefly to bound pressure on
  // the worker pipe. A synchronous client batch is already grouped.
  private post(command: RoomCommand, weight = 1) {
    this.queued += weight
    this.queue.push(command)
    if (this.queue.length > 1) return
    const flush = () => {
      const items = this.queue
      const sent = this.queued
      this.queue = []
      this.queued = 0
      if (!this.worker.connected) return
      this.waiting += sent
      const batch: WorkerInput = { action: 'batch', id: this.id, items }
      this.worker.send(batch, () => {
        this.waiting -= sent
      })
    }
    if (command.action === 'receive' && command.input.type === 'input' && ++this.inputTurns > 16) {
      setTimeout(flush, 1)
      return
    }
    setImmediate(flush)
  }
  private attach(peer: Peer): Connection {
    const { user, mods, maps, lastSave, lastTaunt, lastChat } = peer
    const token = ++this.sequence
    this.peers.set(token, peer)
    this.tokens.set(peer, token)
    return {
      token,
      user,
      mods,
      maps,
      ...(lastSave !== undefined ? { lastSave } : {}),
      ...(lastTaunt !== undefined ? { lastTaunt } : {}),
      ...(lastChat !== undefined ? { lastChat } : {}),
      ...(peer.room ? { room: peer.room } : {}),
    }
  }
  private detach(token: number) {
    const peer = this.peers.get(token)
    if (!peer) return
    this.tokens.delete(peer)
    this.peers.delete(token)
    if (peer.room === this.id) delete peer.room
  }
  receive(peer: Peer, input: ClientMessage) {
    check(!this.closing, 'ROOM_UNAVAILABLE')
    const weight = input.type === 'inputs' ? input.intents.length : 1
    check(this.waiting + this.queued + weight <= 4096, 'RATE_LIMIT')
    const token = this.tokens.get(peer)
    if (!token) {
      check(!peer.room && (input.type === 'join' || input.type === 'watch'), 'NOT_IN_ROOM')
      const joining = this.attach(peer)
      peer.room = this.id
      this.post({ action: 'receive', token: joining.token, input, joining })
    } else this.post({ action: 'receive', token, input }, weight)
  }
  disconnect(peer: Peer) {
    const token = this.tokens.get(peer)
    if (token) {
      this.detach(token)
      this.post({ action: 'disconnect', token })
    }
  }
  private store({ write, notify }: Extract<RoomOutput, { action: 'store' }>) {
    try {
      check(write.args[0].id === this.id, 'WRONG_ROOM')
      if (write.method === 'start') this.library.start(...write.args)
      else if (write.method === 'finish') this.library.finish(...write.args)
      else {
        const entry = this.library.save(...write.args)
        if (entry && notify)
          for (const token of notify) this.peers.get(token)?.send({ type: 'saved', entry })
      }
    } catch (e) {
      console.error('Room storage failed', this.id, e)
      for (const peer of this.peers.values()) peer.send({ type: 'error', code: 'STORAGE_ERROR' })
      if (write.method === 'start') this.close()
    }
  }
  close() {
    if (!this.closing) {
      this.closing = true
      this.post({ action: 'close' })
    }
    return this.done
  }
}
