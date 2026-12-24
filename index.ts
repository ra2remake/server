import { createServer } from 'node:http'
import { availableParallelism } from 'node:os'
import { resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { WebSocketServer, WebSocket } from 'ws'
import {
  defaultPort,
  maxClientMessageLength,
  type ClientMessage,
} from '@ra2remake/engine/apps/network.js'
import { check, integer } from '@ra2remake/engine/packages/contracts/data.js'
import { serverContent, type Content } from './content.js'
import { Library } from './storage.js'
import { socketWriter, type Encoded } from './socket-writer.js'
import { Rooms, failure, inputCount, type Peer } from './rooms.js'
export { serverContent }
// Room processes are started lazily. Leave CPU for the socket loop, zlib
// and the local client, and ample memory for a map, snapshots and replay.
function roomCapacity() {
  return Math.min(
    8,
    Math.floor(availableParallelism() / 2),
    Math.floor(process.availableMemory() / (1536 * 1024 * 1024)),
  )
}
export interface ServerOptions {
  root?: string
  host?: string
  port?: number
  database?: string
  content?: Content
  origins?: readonly string[]
  workers?: number
}
export async function startServer(options: ServerOptions = {}) {
  const parent = fileURLToPath(new URL('../../', import.meta.url))
  const installed = parent.replaceAll('\\', '/').includes('/node_modules/')
  const root = resolve(options.root ?? process.env.RA2REMAKE_ROOT ?? (installed ? process.cwd() : parent))
  const host = options.host ?? process.env.SERVER_HOST ?? '127.0.0.1'
  const port = integer(
    options.port ?? Number(process.env.SERVER_PORT ?? process.env.PORT ?? defaultPort),
    'port',
    0,
    65535,
  )
  const content = options.content ?? serverContent({ root })
  const dbPath =
    options.database ??
    process.env.SERVER_DATABASE ??
    resolve(process.env.RTS_USER_DATA ?? resolve(root, '.local'), 'server', 'matches.sqlite')
  const workers = integer(
    options.workers ?? Number(process.env.SERVER_WORKERS ?? roomCapacity()),
    'workers',
    0,
    64,
  )
  const library = new Library(dbPath)
  const rooms = new Rooms(content, library, workers)
  const http = createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/health') {
      res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
      res.end(
        JSON.stringify({
          ok: true,
          developer: content.developer,
          mods: content.mods.map((m) => m.id),
          maps: content.maps.length,
        }),
      )
    } else {
      res.writeHead(404)
      res.end()
    }
  })
  const origins = options.origins ?? process.env.SERVER_ORIGINS?.split(',') ?? []
  const ws = new WebSocketServer({
    server: http,
    maxPayload: 2 * 1024 * 1024,
    perMessageDeflate: {
      // Consecutive views repeat many fields. Keep the outbound dictionary
      // private to this connection unless the client requests a reset.
      // ws applies its own threshold only with context takeover disabled.
      threshold: 384,
      clientNoContextTakeover: true,
      zlibDeflateOptions: { level: 5, memLevel: 7 },
    },
    verifyClient: ({ origin, req }: { origin: string; req: import('node:http').IncomingMessage }) =>
      ['/', '/battle'].includes(req.url ?? '') &&
      (!origin ||
        /^https?:\/\/(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$/.test(origin) ||
        origins.includes(origin)),
  })
  const pending = new Set<WebSocket>()
  // Frames and recordings are immutable. Lobby messages may reuse live rooms.
  const encoded = new WeakMap<object, Encoded>()
  ws.on('connection', (socket) => {
    let budget = 512,
      at = Date.now()
    const send = socketWriter(socket)
    const peer: Peer = {
      user: '',
      mods: [],
      maps: new Set(),
      sendEncoded: send,
      send(packet) {
        if (packet.type !== 'frame' && packet.type !== 'recording') {
          const json = JSON.stringify(packet)
          return send(packet.type === 'download' || packet.type === 'replay' ? Buffer.from(json) : json)
        }
        let data = encoded.get(packet)
        if (data === undefined) {
          const json = JSON.stringify(packet)
          data = packet.type === 'recording' ? Buffer.from(json) : json
          encoded.set(packet, data)
        }
        send(data)
      },
    }
    const timeout = setTimeout(() => {
      if (!peer.user) socket.close(1008, 'LOGIN_REQUIRED')
    }, 20000)
    socket.on('pong', () => pending.delete(socket))
    socket.on('message', (bytes, binary) => {
      try {
        const now = Date.now()
        budget = Math.min(512, budget + (now - at) / 5) - 1
        at = now
        check(budget >= 0, 'RATE_LIMIT')
        check(!binary, 'INVALID_MESSAGE')
        const data = bytes.toString()
        check(!peer.user || data.length <= maxClientMessageLength, 'INVALID_MESSAGE')
        const msg = JSON.parse(data) as ClientMessage
        if (msg?.type === 'inputs') {
          // Charge each intent, including the first one counted above.
          budget -= inputCount(msg.intents) - 1
          check(budget >= 0, 'RATE_LIMIT')
        }
        rooms.receive(peer, msg)
      } catch (e) {
        peer.send(failure(e))
      }
    })
    socket.on('error', () => socket.terminate())
    socket.on('close', () => {
      clearTimeout(timeout)
      pending.delete(socket)
      try {
        rooms.disconnect(peer)
      } catch (e) {
        console.error('Disconnect failed', e)
      }
    })
  })
  await new Promise<void>((yes, no) => {
    // ws also forwards the underlying HTTP server's listen errors.
    const fail = (e: Error) => {
      ws.close()
      library.close()
      no(e)
    }
    ws.once('error', fail)
    http.listen(port, host, () => {
      ws.off('error', fail)
      ws.on('error', (err) => console.error('WebSocket server', err))
      yes()
    })
  })
  const address = http.address()
  check(address && typeof address !== 'string', 'LISTEN_FAILED')
  let tick: NodeJS.Timeout | NodeJS.Immediate
  // One I/O turn may be insufficient to complete a deflate and write,
  // particularly on Windows. Let queued writes, reads and pongs run
  // between expensive in-process ticks. Keep a handle for shutdown.
  function poll(turns = 0) {
    if (turns) {
      tick = setImmediate(poll, turns - 1)
      return
    }
    const wait = rooms.poll()
    tick = wait <= 0 ? setImmediate(poll, 15) : setTimeout(poll, wait)
  }
  poll()
  const heartbeat = setInterval(() => {
    for (const client of ws.clients) {
      if (pending.has(client)) client.terminate()
      else if (client.readyState === WebSocket.OPEN) {
        pending.add(client)
        client.ping()
      }
    }
  }, 15000)
  let closed = false
  return {
    url: 'ws://' + (host.includes(':') ? '[' + host + ']' : host) + ':' + address.port + '/battle',
    content,
    workers,
    workerUsage: () => rooms.workerUsage(),
    dbPath,
    async close() {
      if (closed) return
      closed = true
      if ('refresh' in tick) clearTimeout(tick)
      else clearImmediate(tick)
      clearInterval(heartbeat)
      const closing = rooms.close()
      for (const client of ws.clients) client.terminate()
      ws.close()
      await closing
      library.close()
      await new Promise<void>((done) => http.close(() => done()))
    },
  }
}
