import { WebSocket } from 'ws'

const maxQueue = 8 * 1024 * 1024
const fragment = 64 * 1024

// Both forms are text messages. Only archives arrive pre-encoded as UTF-8
// so a single buffer (including one IPC copy) serves all eligible players.
export type Encoded = string | Buffer

// An archive can exceed the socket queue limit on its own. Send one
// fragment per write callback so ping and pong can still get through.
// Keep later messages in order, charging them to the same queue limit.
export function socketWriter(socket: WebSocket) {
  let active: { data: Buffer; offset: number; waiting: Encoded[]; bytes: number } | undefined
  function abort() {
    active = undefined
    if (socket.readyState === WebSocket.OPEN) socket.terminate()
  }
  function advance(error?: Error | null) {
    const current = active
    if (!current) return
    if (error || socket.readyState !== WebSocket.OPEN) return abort()
    const { data, offset } = current
    if (offset === data.length) {
      active = undefined
      for (const packet of current.waiting) send(packet)
      return
    }
    let end = Math.min(data.length, offset + fragment)
    // Keep each fragment valid UTF-8 even for a multibyte room name.
    while (end > offset && end < data.length && (data[end]! & 0xc0) === 0x80) end--
    if (end === offset) return abort()
    current.offset = end
    socket.send(data.subarray(offset, end), { binary: false, fin: end === data.length }, advance)
  }
  function send(data: Encoded) {
    if (socket.readyState !== WebSocket.OPEN) return
    const queued = socket.bufferedAmount
    if (queued > maxQueue) return abort()
    if (active) {
      active.bytes += Buffer.byteLength(data)
      if (queued + active.bytes > maxQueue) return abort()
      active.waiting.push(data)
    } else if (typeof data !== 'string' && data.length > fragment) {
      active = { data, offset: 0, waiting: [], bytes: 0 }
      advance()
    } else {
      // With context takeover ws skips its size threshold. Avoid deflate
      // for small packets or behind a backlog of catch-up ticks.
      const compress = queued <= 16 * 1024 && (data.length >= 192 || Buffer.byteLength(data) >= 192)
      socket.send(data, { binary: false, compress })
    }
  }
  return send
}
