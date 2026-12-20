import { createServer } from 'node:http'
import { resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { WebSocketServer, WebSocket } from 'ws'
import { defaultPort, type ClientMessage } from '@ra2remake/engine/apps/network.js'
import { check, integer } from '@ra2remake/engine/packages/contracts/data.js'
import { serverContent, type Content } from './content.js'
import { Library } from './storage.js'
import { Rooms, type Peer } from './rooms.js'
export { serverContent }
export interface ServerOptions {
  root?: string
  host?: string
  port?: number
  database?: string
  content?: Content
  origins?: readonly string[]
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
  const library = new Library(dbPath)
  const rooms = new Rooms(content, library)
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
      threshold: 2048,
      serverNoContextTakeover: true,
      clientNoContextTakeover: true,
      zlibDeflateOptions: { level: 2 },
    },
    verifyClient: ({ origin, req }: { origin: string; req: import('node:http').IncomingMessage }) =>
      ['/', '/battle'].includes(req.url ?? '') &&
      (!origin ||
        /^https?:\/\/(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$/.test(origin) ||
        origins.includes(origin)),
  })
  const pending = new Set<WebSocket>()
  ws.on('connection', (socket) => {
    let budget = 512,
      at = Date.now()
    const peer: Peer = {
      user: '',
      mods: [],
      maps: new Set(),
      send(packet) {
        if (socket.readyState !== WebSocket.OPEN) return
        if (socket.bufferedAmount > 8 * 1024 * 1024) {
          socket.terminate()
          return
        }
        socket.send(JSON.stringify(packet))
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
        check(!binary && (!peer.user || bytes.toString().length <= 65536), 'INVALID_MESSAGE')
        const msg = JSON.parse(bytes.toString()) as ClientMessage
        rooms.receive(peer, msg)
      } catch (e) {
        const code = e instanceof Error ? (e.message.split(' ')[0] ?? '') : ''
        peer.send({ type: 'error', code: /^[A-Z][A-Z0-9_]{1,64}$/.test(code) ? code : 'INVALID_MESSAGE' })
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
  const tick = setInterval(() => rooms.poll(), 10)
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
    dbPath,
    async close() {
      if (closed) return
      closed = true
      clearInterval(tick)
      clearInterval(heartbeat)
      rooms.close()
      for (const client of ws.clients) client.terminate()
      ws.close()
      library.close()
      await new Promise<void>((done) => http.close(() => done()))
    },
  }
}
