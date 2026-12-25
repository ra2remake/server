import { allied } from '@ra2remake/engine/modules/tactics/api.js'
import type { Beacon } from '@ra2remake/engine/apps/network.js'
import { randomUUID } from 'node:crypto'
import { check, integer, record } from '@ra2remake/engine/packages/contracts/data.js'
import { localMatch, type LocalMatch, type Archive } from '@ra2remake/engine/apps/local-match.js'
import {
  defeatViews,
  maxInputBatch,
  missingMods,
  networkVersion,
  type ClientMessage,
  type CreateRoom,
  type Room,
  type ModRef,
  type ServerMessage,
  spectatorLimit,
  type ViewGrant,
} from '@ra2remake/engine/apps/network.js'
import { arrange, customize, occupied, owns, policies, roster, slot, unready } from './roster.js'
import { encodeFrame, SharedEdits } from '@ra2remake/engine/apps/network-output.js'
import type { Delta, ObservationPort } from '@ra2remake/engine/packages/output/index.js'
import type { Row, Info, Signal } from '@ra2remake/engine/modules/tactics/api.js'
import { sourceOf, type Content } from './content.js'
import type { Encoded } from './socket-writer.js'
import type { StoredRoom } from './storage.js'
import { RoomProcess, type RoomChannel, type Store } from './room-process.js'

export function inputCount(intents: unknown) {
  check(Array.isArray(intents) && intents.length > 0 && intents.length <= maxInputBatch, 'INVALID_INPUT')
  return intents.length
}
export function failure(error: unknown): ServerMessage {
  const code = error instanceof Error ? (error.message.split(' ')[0] ?? '') : ''
  return { type: 'error', code: /^[A-Z][A-Z0-9_]{1,64}$/.test(code) ? code : 'INVALID_MESSAGE' }
}

function fileTooLarge(error: unknown) {
  return error instanceof Error && error.message === 'FILE_TOO_LARGE'
}

export interface Peer {
  send: (message: ServerMessage) => void
  sendEncoded?: (data: Encoded) => void
  user: string
  mods: ModRef[]
  maps: Set<string>
  room?: string
  lastChat?: number
  lastTaunt?: number
  lastSave?: number
}
type Prepared = ReturnType<Content['prepare']>
type Relay = (peers: ReadonlySet<Peer>, data: Encoded) => void
// A player and any spectators with the same grant consume one authorized
// stream. Keep the grant, private state, events and history separate.
// Other streams may reuse edits between identical public values only.
function stream(output: ObservationPort<Row, Info, Signal>, relay?: Relay, shared?: SharedEdits) {
  const peers = new Set<Peer>()
  const view = output.query()
  const rows = new Map(view.rows.map((row) => [row.id, row]))
  let previous = view.info
  let delta: Delta<Row, Info> | undefined
  let events: readonly Signal[] = []
  const flush = () => {
    if (!delta) return
    const frame = encodeFrame(previous, delta, events, rows, shared)
    for (const id of delta.leftVisibility) rows.delete(id)
    for (const row of delta.rows) rows.set(row.id, row)
    previous = delta.info
    delta = undefined
    events = []
    if (relay) relay(peers, JSON.stringify(frame))
    else for (const peer of peers) peer.send(frame)
  }
  const close = output.subscribe(['state', 'events'], (note) => {
    if (note.kind === 'delta') {
      flush()
      delta = note
    } else if (note.kind === 'events') events = note.events
  })
  return { peers, flush, close }
}
type Table = {
  room: Room
  setup: CreateRoom
  // A restored lobby has fixed seats. Ordinary lobbies always prepare a
  // new match with the final seats, so need not retain the parsed map.
  restoredSetup?: Prepared
  source?: Archive
  saved?: string
  worker?: RoomChannel
  game?: LocalMatch
  subscriptions: Map<string, { close: () => void }>
  streams: Map<number, ReturnType<typeof stream>>
  shared?: SharedEdits
  rate: number
  next: number
  deadline: number
  beacons?: Beacon[]
  nextBeacon?: number
  checkpoint: number
}
const label = (s: unknown, max: number) => {
  check(typeof s === 'string', 'INVALID_NAME')
  const name = s.normalize('NFC').trim()
  check(
    name.length &&
      name.length <= max &&
      !/[\u0000-\u001f\u007f-\u009f\u202a-\u202e\u2066-\u2069]/.test(name),
    'INVALID_NAME',
  )
  return name
}
function checkSetup(setup: CreateRoom) {
  check(record(setup) && record(setup.settings), 'INVALID_ROOM')
  setup.name = label(setup.name, 48)
  check(typeof setup.map === 'string' && /^[a-f0-9]{64}$/.test(setup.map), 'INVALID_MAP')
  check(
    Array.isArray(setup.enabled) &&
      setup.enabled.length > 0 &&
      setup.enabled.length <= 256 &&
      setup.enabled.every((id) => typeof id === 'string') &&
      new Set(setup.enabled).size === setup.enabled.length,
    'INVALID_MODS',
  )
  integer(setup.seed, 'seed', 0, 0xffffffff)
  const { slots, colors } = setup
  check(
    Array.isArray(slots) &&
      slots.length >= 2 &&
      slots.length <= 16 &&
      slots.every((id) => typeof id === 'string' && id.length <= 96),
    'INVALID_SLOTS',
  )
  check(
    Array.isArray(colors) &&
      (!colors.length ||
        (colors.length === slots.length + 1 &&
          new Set(colors.slice(1).map((c, i) => (c === '?' ? i : String(c).toLowerCase()))).size ===
            slots.length &&
          colors.every(
            (c, i) => typeof c === 'string' && ((i > 0 && c === '?') || /^#[a-f0-9]{6}$/i.test(c)),
          ))),
    'INVALID_COLORS',
  )
  check(slots[integer(setup.seat, 'seat', 1, slots.length) - 1] === 'open', 'SEAT_NOT_OPEN')
}
function requireMods(peer: Peer, mods: ModRef[], map: string) {
  const missing = missingMods(mods, peer.mods)
  if (missing.length) {
    peer.send({ type: 'error', code: 'MISSING_MODS', missing })
    return false
  }
  check(peer.maps.has(map), 'MISSING_MAP')
  return true
}

export class Rooms {
  private readonly users = new Map<string, Peer>()
  private readonly tables = new Map<string, Table>()
  private readonly workers = new Set<RoomProcess>()
  private pendingLists = new Set<Peer>()
  private listTimer?: NodeJS.Timeout
  constructor(
    private readonly content: Content,
    private readonly library: Store,
    private readonly workerLimit = 0,
    private readonly notify?: (room?: Room) => void,
    private readonly relay?: Relay,
  ) {}
  // Only the parent authenticates users. Each child-side Rooms instance
  // adopts one room and runs the same authority, grants and timeout rules.
  attach(peer: Peer) {
    check(this.notify && !this.users.has(peer.user), 'INVALID_CONNECTION')
    this.users.set(peer.user, peer)
  }
  adopt(room: Room, setup: CreateRoom, source?: Archive) {
    check(
      this.notify && !this.tables.size && !missingMods(room.mods, this.content.mods).length,
      'INVALID_ROOM',
    )
    const table: Table = {
      room,
      setup,
      ...(source ? { source } : {}),
      subscriptions: new Map(),
      streams: new Map(),
      rate: 0,
      next: 0,
      deadline: 0,
      checkpoint: 0,
    }
    this.tables.set(room.id, table)
    this.launch(table)
  }
  private directory(): ServerMessage {
    return {
      type: 'rooms',
      rooms: [...this.tables.values()].map((t) => t.room).filter((r) => r.phase !== 'ended'),
    }
  }
  private list(p: Peer) {
    // A login or an explicit request always gets the latest state immediately.
    this.pendingLists.delete(p)
    p.send(this.directory())
  }
  // A wave of joins can otherwise put hundreds of obsolete directory
  // snapshots ahead of a player's loading data and heartbeat. Only merge
  // passive lobby updates. Never defer a packet for a participant.
  private refresh(p: Peer) {
    if (!p.sendEncoded) return this.list(p)
    this.pendingLists.add(p)
    this.listTimer ??= setTimeout(() => {
      delete this.listTimer
      const waiting = this.pendingLists
      this.pendingLists = new Set()
      let json: string | undefined
      for (const peer of waiting) {
        if (peer.room || this.users.get(peer.user) !== peer) continue
        if (peer.sendEncoded) peer.sendEncoded((json ??= JSON.stringify(this.directory())))
        else this.list(peer)
      }
    }, 100)
  }
  private publish(t: Table) {
    this.notify?.(t.room)
    for (const peer of this.users.values()) {
      if (peer.room === t.room.id) peer.send({ type: 'room', room: t.room })
      else if (!peer.room) this.refresh(peer)
    }
  }
  private hello(p: Peer, msg: Extract<ClientMessage, { type: 'hello' }>) {
    check(!p.user, 'ALREADY_CONNECTED')
    check(msg.version === networkVersion, 'INCOMPATIBLE_PROTOCOL')
    const user = label(msg.user, 32)
    check(!this.users.has(user), 'NAME_IN_USE')
    const { mods, maps } = msg
    check(
      Array.isArray(mods) &&
        mods.length <= 512 &&
        mods.every(
          (m) =>
            record(m) &&
            typeof m.id === 'string' &&
            typeof m.version === 'string' &&
            typeof m.digest === 'string',
        ) &&
        new Set(mods.map((m) => m.id)).size === mods.length,
      'INVALID_MODS',
    )
    check(
      Array.isArray(maps) &&
        maps.length <= 30000 &&
        maps.every((h) => typeof h === 'string' && /^[0-9a-f]{64}$/.test(h)),
      'INVALID_MAPS',
    )
    const supported = this.content.mods.filter((m) => !missingMods([m], mods).length)
    const available = new Set(maps)
    this.library.login(user)
    p.user = user
    p.mods = supported
    p.maps = new Set(this.content.maps.filter((id) => available.has(id)))
    this.users.set(user, p)
    p.send({
      type: 'welcome',
      version: networkVersion,
      user,
      mods: supported,
      maps: [...p.maps],
      bots: this.content.bots
        .filter((bot) => supported.some((m) => m.id === bot.owner))
        .map(({ owner, id, label, preferred }) => ({ owner, id, label, preferred })),
    })
    this.list(p)
  }
  private members(t: Table) {
    return [...this.users.values()].filter((p) => p.room === t.room.id)
  }
  private broadcast(t: Table, message: ServerMessage) {
    for (const p of this.members(t)) p.send(message)
  }
  private drop(t: Table, user: string, reason = 'KICKED') {
    const p = this.users.get(user)
    t.subscriptions.get(user)?.close()
    t.subscriptions.delete(user)
    t.room.audience = t.room.audience.filter((s) => s.user !== user)
    if (p && p.room === t.room.id) {
      delete p.room
      p.send({ type: 'left', reason })
    }
  }
  private compatible(p: Peer, setup: CreateRoom, required?: ModRef[]) {
    checkSetup(setup)
    const missing = setup.enabled.filter((id) => !p.mods.some((m) => m.id === id))
    if (missing.length) {
      p.send({ type: 'error', code: 'MISSING_MODS', missing })
      return
    }
    const mods = setup.enabled.map((id) => p.mods.find((m) => m.id === id)!)
    if (!requireMods(p, required ?? mods, setup.map)) return
    return mods
  }
  private create(
    p: Peer,
    setup: CreateRoom,
    resume?: { archive: Archive; config: StoredRoom; text: string },
  ) {
    check(!p.room && this.tables.size < 64, 'ROOM_UNAVAILABLE')
    const mods = this.compatible(p, setup, resume?.config.mods)
    if (!mods) return
    if (!resume) delete setup.seatIds
    const prepared = this.content.prepare(setup)
    const seats = roster(this.content, setup)
    for (const s of seats) {
      if (s.bot) check(prepared.bots.includes(s.bot), 'UNKNOWN_BOT')
      const user = resume
        ? resume.config.seats[s.player - 1]?.user
        : s.player === setup.seat
          ? p.user
          : undefined
      if (user) Object.assign(s, { user, connected: user === p.user })
    }
    const room: Room = {
      id: randomUUID(),
      name: setup.name,
      mods,
      host: p.user,
      revision: 1,
      audience: [],
      seed: setup.seed,
      policies: policies(setup),
      launch: prepared.launch,
      seats,
      bots: prepared.bots,
      phase: 'lobby',
      ...(resume ? { restored: resume.archive.end } : {}),
    }
    check(owns(room, p.user), 'NOT_A_PARTICIPANT')
    const t: Table = {
      room,
      setup,
      ...(resume ? { source: resume.archive, saved: resume.text, restoredSetup: prepared } : {}),
      subscriptions: new Map(),
      streams: new Map(),
      rate: 0,
      next: 0,
      deadline: 0,
      checkpoint: 0,
    }
    p.room = room.id
    this.tables.set(room.id, t)
    this.publish(t)
  }
  private changed(t: Table, reset = false) {
    if (reset) unready(t.room)
    t.room.revision++
    this.publish(t)
  }
  private configure(p: Peer, t: Table, setup: CreateRoom, revision: number) {
    const { room } = t
    check(room.host === p.user, 'HOST_ONLY')
    check(!t.source && room.phase === 'lobby', 'SEATS_LOCKED')
    check(room.revision === revision, 'STALE_SETTINGS')
    check(!owns(room, p.user)?.ready, 'ALREADY_READY')
    const mods = this.compatible(p, setup)
    if (!mods) return
    delete setup.seatIds
    const options = policies(setup)
    const changed = setup.map !== t.setup.map
    const edition = setup.enabled.join() !== t.setup.enabled.join()
    const members = this.members(t)
    check(
      members.every((m) => m.maps.has(setup.map) && !missingMods(mods, m.mods).length),
      'INCOMPATIBLE_PLAYERS',
    )
    let seats = structuredClone(room.seats)
    const overflow: string[] = []
    if (changed) {
      check(
        setup.slots.length ===
          (this.content.lobby(setup.map)?.maxPlayers ?? this.content.capacity(setup.map)),
        'INVALID_SLOTS',
      )
      setup.slots.fill('open')
      seats = roster(this.content, setup)
      const people = room.seats
        .filter((s) => s.user)
        .sort((a, b) => Number(b.user === p.user) - Number(a.user === p.user))
      for (const [i, s] of people.entries()) {
        const target = seats[i]
        if (!target) {
          overflow.push(s.user!)
          continue
        }
        target.user = s.user!
        target.connected = true
        const fixed = this.content.lobby(setup.map)?.seats?.[i]
        if (fixed?.team === undefined) target.team = s.team
        if (!edition && !fixed?.country) target.country = s.country
      }
    } else if (edition) {
      const defaults = roster(this.content, setup)
      for (const s of seats) s.country = defaults[s.player - 1]!.country
    }
    const config = arrange(this.content, setup, seats, room.host)
    const prepared = this.content.prepare(config)
    for (const s of seats) if (s.bot && !prepared.bots.includes(s.bot)) delete s.bot
    if (options.spectators === 'off') {
      check(!room.audience.some((a) => a.user === room.host), 'HOST_SPECTATING')
      for (const a of room.audience) this.drop(t, a.user)
    }
    for (const user of overflow) {
      if (options.spectators !== 'off' && room.audience.length < spectatorLimit)
        room.audience.push({ user, progress: 0 })
      else this.drop(t, user)
    }
    t.setup = config
    Object.assign(room, {
      seats,
      mods,
      seed: setup.seed,
      policies: options,
      launch: prepared.launch,
      bots: prepared.bots,
    })
    this.changed(t, true)
  }
  private join(p: Peer, id: string, n: number) {
    const t = this.tables.get(id)
    check(!p.room && t, 'ROOM_UNAVAILABLE')
    if (t.worker) return t.worker.receive(p, { type: 'join', room: id, seat: n })
    const { room } = t
    if (!requireMods(p, room.mods, room.launch.map.hash)) return
    const target = slot(room, n)
    check(
      !target.closed && !target.bot && !target.connected && (!target.user || target.user === p.user),
      'SEAT_NOT_OPEN',
    )
    check(
      room.phase === 'lobby' || (room.phase === 'paused' && target.user === p.user),
      'ALREADY_STARTED',
    )
    check(!room.seats.some((s) => s.user === p.user && s !== target), 'RESERVED_SEAT')
    p.room = id
    Object.assign(target, { user: p.user, connected: true })
    this.changed(t)
    if (t.game) this.bind(t, p)
  }
  private watch(p: Peer, id: string) {
    const t = this.tables.get(id)
    check(t && (!p.room || p.room === id), 'ROOM_UNAVAILABLE')
    if (t.worker) return t.worker.receive(p, { type: 'watch', room: id })
    const { room } = t
    check(room.policies.spectators !== 'off' && room.phase !== 'ended', 'NO_SPECTATORS')
    check(room.audience.length < spectatorLimit, 'SPECTATORS_FULL')
    check(!room.audience.some((s) => s.user === p.user), 'ALREADY_IN_ROOM')
    if (!requireMods(p, room.mods, room.launch.map.hash)) return
    const own = owns(room, p.user)
    if (own) {
      check(!t.source && room.phase === 'lobby', 'SEATS_LOCKED')
      check(!own.ready, 'ALREADY_READY')
      delete own.user
      delete own.connected
    } else check(!room.seats.some((s) => s.user === p.user), 'RESERVED_SEAT')
    room.audience.push({ user: p.user, progress: 0 })
    p.room = id
    if (own) this.changed(t)
    else this.publish(t)
    if (t.game) this.bind(t, p)
  }
  private grant(t: Table, p: Peer, focus?: number): ViewGrant {
    const game = t.game!,
      { room } = t
    const own = owns(room, p.user)
    const readOnly = !own || !!own.defeated
    let choices: number[]
    if (!own) {
      choices = [...game.players]
      if (room.policies.spectators === 'all') choices.unshift(0)
    } else if (own.defeated) {
      const teams = game.rules.map.match!.teams
      choices = defeatViews(game.players, teams, own.player, room.policies.defeated)
    } else choices = [own.player]
    const selected = focus ?? choices[0]!
    check(choices.includes(selected), 'FORBIDDEN_SEAT')
    return { focus: selected, choices, readOnly }
  }
  // A new grant always starts with a fresh projection. A joining spectator
  // receives no live deltas until it has actually bound its WebSocket seat.
  private markers(t: Table, p: Peer) {
    const seat = owns(t.room, p.user)
    return seat ? (t.beacons ?? []).filter((b) => allied(t.game!.rules, b.owner, seat.player)) : []
  }
  private bind(t: Table, p: Peer, change = false, focus?: number) {
    const game = t.game!,
      grant = this.grant(t, p, focus)
    const output = grant.focus === 0 ? game.overview() : game.observe(grant.focus)
    const view = output.query()
    const user = p.user
    t.subscriptions.get(user)?.close()
    if (change) p.send({ type: 'projection', grant, view })
    else
      p.send({
        type: 'begin',
        beacons: this.markers(t, p),
        room: t.room,
        player: view.info.player,
        hash: game.simulationHash,
        view,
        rate: t.rate,
        grant,
      })
    if (!change && t.room.audience.some((a) => a.user === user)) return
    const channel =
      t.streams.get(grant.focus) ?? stream(output, this.relay, (t.shared ??= new SharedEdits()))
    t.streams.set(grant.focus, channel)
    channel.peers.add(p)
    t.subscriptions.set(user, {
      close() {
        channel.peers.delete(p)
        if (!channel.peers.size) {
          channel.close()
          t.streams.delete(grant.focus)
        }
      },
    })
  }
  private start(t: Table) {
    const { room } = t
    check(room.phase === 'lobby', 'ALREADY_STARTED')
    check(
      room.seats.filter(occupied).length >=
        Math.max(2, this.content.lobby(room.launch.map.hash)?.minPlayers ?? 1) &&
        room.seats.every((s) => !s.user || s.connected),
      'WAITING_FOR_PLAYERS',
    )
    check(
      room.seats.every((s) => !s.user || s.ready),
      'NOT_READY',
    )
    room.phase = 'confirming'
    this.changed(t)
    if (!room.seats.some((s) => s.user)) this.launch(t)
  }
  private launch(t: Table) {
    const { room } = t
    try {
      const content = sourceOf(this.content)
      if (content && this.workerLimit) {
        // Spread rooms over the requested processes before reusing a
        // process. Keep expensive simulation off the socket/SQLite loop.
        const live = [...this.workers].filter((worker) => worker.available)
        let host: RoomProcess
        if (live.length < this.workerLimit) {
          host = new RoomProcess()
          this.workers.add(host)
          void host.done.then(() => this.workers.delete(host))
        } else host = live.reduce((a, b) => (a.size <= b.size ? a : b))
        const worker = host.open(
          {
            content,
            room,
            setup: t.setup,
            ...(t.saved ? { saved: t.saved } : {}),
          },
          this.members(t),
          this.library,
          (state) => {
            t.room = state
            for (const peer of this.users.values()) if (!peer.room) this.refresh(peer)
          },
        )
        t.worker = worker
        delete t.saved
        delete t.source
        delete t.restoredSetup
        void worker.done.then(() => {
          this.tables.delete(room.id)
          for (const peer of this.users.values()) if (!peer.room) this.refresh(peer)
        })
        return
      }
      delete t.saved
      const seats = room.seats.filter(occupied).map((s, i) => ({ ...s, player: i + 1, progress: 0 }))
      const setup = t.source ? t.setup : arrange(this.content, t.setup, seats, room.host)
      if (!t.source && this.content.lobby(setup.map)?.seats)
        setup.seatIds = room.seats.filter(occupied).map((s) => s.player)
      const prepared = t.restoredSetup ?? this.content.prepare(setup)
      prepared.resolvedSeats?.forEach((seat, i) => Object.assign(seats[i]!, seat))
      const game = localMatch(prepared.packs, prepared.id, setup.seed, false, {
        multiplayer: true,
        strategies: seats.map((s) => s.bot ?? 'manual'),
        ...(prepared.controllers ? { controllers: prepared.controllers } : {}),
        ...(t.source ? { file: t.source } : {}),
      })
      try {
        check(
          game.players.length === seats.length && game.players.every((id, i) => id === seats[i]!.player),
          'PLAYER_MISMATCH',
        )
        for (const s of seats)
          if (s.user && game.observe(s.player).query().info.economy?.eliminated) s.defeated = true
        setup.policies = room.policies
        this.library.start({ ...room, seats }, setup)
      } catch (e) {
        game.close()
        throw e
      }
      room.seats = seats
      room.launch = prepared.launch
      t.setup = setup
      t.game = game
      delete t.restoredSetup
      delete t.source
      t.rate = game.rules.tickRate * prepared.rate
      t.deadline = Date.now() + 120000
      t.checkpoint = game.nextTick
      room.phase = 'loading'
      this.publish(t)
      for (const p of this.members(t)) this.bind(t, p)
    } catch (e) {
      this.changed(t, true)
      throw e
    }
  }
  private loaded(t: Table) {
    const { room } = t
    if (!['loading', 'paused'].includes(room.phase)) return
    if (!room.seats.every((s) => !s.user || (s.connected ? s.progress === 100 : !!s.defeated))) return
    if (!room.seats.some((s) => s.user) && !room.audience.some((a) => a.progress === 100)) return
    room.phase = 'playing'
    t.next = performance.now()
    t.deadline = 0
  }
  private ready(p: Peer, t: Table, id: string, hash: string) {
    const spectator = t.room.audience.find((a) => a.user === p.user)
    const member = spectator ?? owns(t.room, p.user)
    check(
      member &&
        member.progress !== 100 &&
        t.room.id === id &&
        t.game &&
        (['loading', 'paused'].includes(t.room.phase) || (spectator && t.room.phase === 'playing')),
      'NOT_LOADING',
    )
    check(t.game.simulationHash === hash, 'INCOMPATIBLE_RULES')
    if (spectator) this.bind(t, p, true)
    member.progress = 100
    this.loaded(t)
    this.publish(t)
  }
  private defeats(t: Table) {
    if (!t.game || t.game.ended) return
    let changed = false
    for (const s of t.room.seats) {
      if (!s.user || s.defeated || !t.game.observe(s.player).query().info.economy?.eliminated) continue
      s.defeated = true
      changed = true
      if (s.connected) this.bind(t, this.users.get(s.user)!, true)
    }
    if (changed) this.publish(t)
  }
  private save(t: Table, automatic: boolean) {
    const game = t.game!
    check(!game.ended, 'GAME_OVER')
    let data: string
    try {
      data = game.saveGame(t.room.launch)
    } catch (error) {
      if (!automatic || !fileTooLarge(error)) throw error
      // Keep the last committed save and wait until the next interval.
      t.checkpoint = game.nextTick
      this.broadcast(t, { type: 'error', code: 'FILE_TOO_LARGE' })
      return
    }
    const entry = this.library.save(t.room, game.nextTick, data, 'save', automatic)
    t.checkpoint = game.nextTick
    if (!automatic && entry) this.broadcast(t, { type: 'saved', entry })
  }
  private finish(t: Table) {
    const game = t.game!
    const players = new Set(this.members(t).filter((peer) => owns(t.room, peer.user)))
    if (players.size || t.room.policies.publicReplay) {
      let data: string | undefined
      try {
        data = game.recording(t.room.launch)
      } catch (error) {
        // The existing file limit still applies. Failure to export a long
        // replay must not cancel the result or the last confirmed save.
        if (!fileTooLarge(error)) throw error
        for (const peer of players) peer.send({ type: 'error', code: 'FILE_TOO_LARGE' })
      }
      if (data !== undefined) {
        if (t.room.policies.publicReplay) this.library.save(t.room, game.nextTick, data, 'replay', true)
        if (players.size) {
          const message: ServerMessage = { type: 'recording', name: t.room.name, data }
          if (this.relay) this.relay(players, Buffer.from(JSON.stringify(message)))
          else for (const peer of players) peer.send(message)
        }
      }
    }
    this.library.finish(t.room, game.ended ? game.results()[0]?.outcome : null)
    if (game.ended) {
      t.room.phase = 'ended'
      this.broadcast(t, { type: 'results', results: game.results() })
      this.publish(t)
    }
  }
  private remove(t: Table, reason: string) {
    this.tables.delete(t.room.id)
    try {
      if (t.game && !t.game.ended) {
        this.save(t, true)
        this.finish(t)
      }
    } finally {
      for (const sub of t.subscriptions.values()) sub.close()
      t.game?.close()
      for (const peer of this.users.values())
        if (peer.room === t.room.id) {
          delete peer.room
          peer.send({ type: 'left', reason })
        }
      for (const peer of this.users.values()) if (!peer.room) this.refresh(peer)
      this.notify?.()
    }
  }
  private leave(p: Peer, disconnected = false) {
    const t = p.room && this.tables.get(p.room)
    if (!t) return
    if (t.worker) return disconnected ? t.worker.disconnect(p) : t.worker.receive(p, { type: 'leave' })
    const { room } = t
    const seat = owns(room, p.user)
    if (seat && !seat.defeated && t.game && room.phase !== 'ended' && !disconnected) {
      this.remove(t, 'PLAYER_LEFT')
      return
    }
    this.drop(t, p.user, 'LEFT')
    if (seat) {
      delete seat.connected
      delete seat.ready
      delete seat.confirmed
      seat.progress = 0
      if (!t.game && !t.source) delete seat.user
      if (room.phase === 'confirming') unready(room)
    }
    const next = this.members(t)
    if (t.game && seat && !seat.defeated && room.phase !== 'ended') {
      // A simultaneous loss of several sockets pauses a single simulation.
      // No commands or ticks are accepted until every seat is back.
      const alreadyPaused = room.phase === 'paused'
      room.phase = 'paused'
      t.deadline = Date.now() + 90000
      if (!alreadyPaused || t.checkpoint !== t.game.nextTick) this.save(t, true)
    } else if (!next.length && room.phase !== 'paused') {
      this.remove(t, 'EMPTY')
      return
    } else if (room.host === p.user && next.length) {
      room.host = next.find((m) => owns(room, m.user))?.user ?? next[0]!.user
    }
    if (seat) room.revision++
    if (seat?.defeated) this.loaded(t)
    this.publish(t)
  }
  disconnect(p: Peer) {
    if (this.users.get(p.user) !== p) return
    this.pendingLists.delete(p)
    this.users.delete(p.user)
    this.leave(p, true)
  }
  receive(p: Peer, raw: unknown) {
    check(record(raw) && typeof raw.type === 'string', 'INVALID_MESSAGE')
    const msg = raw as unknown as ClientMessage
    if (msg.type === 'hello') return this.hello(p, msg)
    check(p.user && this.users.get(p.user) === p, 'LOGIN_REQUIRED')
    if (msg.type === 'inputs') inputCount(msg.intents)
    switch (msg.type) {
      case 'rooms':
        return this.list(p)
      case 'create':
        return this.create(p, msg.room)
      case 'join':
        return this.join(p, msg.room, msg.seat)
      case 'leave':
        return this.leave(p)
      case 'history':
        return p.send({ type: 'history', entries: this.library.history(p.user) })
      case 'restore': {
        check(!p.room, 'ALREADY_IN_ROOM')
        const stored = this.library.read(p.user, integer(msg.id, 'id', 1), 'save')
        return this.create(p, stored.config.setup, stored)
      }
      case 'watch':
        return this.watch(p, msg.room)
      case 'search': {
        check(!p.room && typeof msg.query === 'string' && msg.query.length <= 128, 'INVALID_SEARCH')
        return p.send({
          type: 'public',
          ...this.library.search(msg.query.trim(), integer(msg.offset ?? 0, 'offset', 0)),
        })
      }
      case 'download':
      case 'replay': {
        check(!p.room, 'ALREADY_IN_ROOM')
        const stored = this.library.read(p.user, integer(msg.id, 'id', 1), 'replay')
        if (msg.type === 'download')
          p.send({ type: 'download', data: stored.text, name: stored.config.setup.name })
        else if (requireMods(p, stored.config.mods, stored.archive.launch.map.hash))
          p.send({ type: 'replay', data: stored.text })
        return
      }
    }
    const t = p.room && this.tables.get(p.room)
    check(t, 'NOT_IN_ROOM')
    if (t.worker) return t.worker.receive(p, msg)
    const { room, game } = t
    const own = owns(room, p.user)
    const viewer = room.audience.find((s) => s.user === p.user)
    check(own || viewer, 'NOT_IN_ROOM')
    switch (msg.type) {
      case 'taunt':
      case 'beacon':
      case 'removeBeacon': {
        check(
          game && msg.room === room.id && room.phase === 'playing' && own && !own.defeated,
          'NOT_PLAYING',
        )
        const owner = own.player
        if (msg.type === 'taunt') {
          const clip = integer(msg.clip, 'clip', 0, 8)
          const now = Date.now()
          if (p.lastTaunt && now - p.lastTaunt < 250) return
          p.lastTaunt = now
          return this.broadcast(t, { type: 'taunt', player: owner, clip })
        }
        const points = (t.beacons ??= [])
        if (msg.type === 'beacon') {
          const x = integer(msg.x, 'x', 0, game.rules.map.width - 1),
            y = integer(msg.y, 'y', 0, game.rules.map.height - 1)
          const text = msg.text === '' ? '' : label(msg.text, 80)
          if (points.filter((b) => b.owner === owner).length >= 5)
            points.splice(
              points.findIndex((b) => b.owner === owner),
              1,
            )
          t.nextBeacon = (t.nextBeacon ?? 0) + 1
          points.push({ id: t.nextBeacon, owner, x, y, text })
        } else {
          const at = points.findIndex((b) => b.id === msg.id && b.owner === owner)
          check(at !== -1, 'INVALID_BEACON')
          points.splice(at, 1)
        }
        for (const peer of this.members(t)) {
          const seat = owns(room, peer.user)
          if (seat && allied(game.rules, owner, seat.player))
            peer.send({ type: 'beacons', points: this.markers(t, peer) })
        }
        return
      }
      case 'chat': {
        const text = label(msg.text, 240)
        const time = Date.now()
        check(!p.lastChat || time - p.lastChat >= 250, 'RATE_LIMIT')
        p.lastChat = time
        return this.broadcast(t, { type: 'chat', user: p.user, text, time })
      }
      case 'configure':
        return this.configure(p, t, msg.room, msg.revision)
      case 'customize': {
        check(room.phase === 'lobby' && !t.source, 'SEATS_LOCKED')
        const seats = customize(this.content, room, p.user, msg.seat, msg.settings)
        const setup = arrange(this.content, t.setup, seats, room.host)
        const prepared = this.content.prepare(setup)
        room.seats = seats
        room.launch = prepared.launch
        t.setup = setup
        return this.changed(t)
      }
      case 'seat': {
        check(room.phase === 'lobby' && !t.source, 'SEATS_LOCKED')
        check(!own?.ready, 'ALREADY_READY')
        const target = slot(room, msg.seat)
        check(!target.closed && !occupied(target), 'SEAT_NOT_OPEN')
        if (own) {
          delete own.user
          delete own.connected
          delete own.ready
        }
        if (viewer) room.audience = room.audience.filter((a) => a !== viewer)
        target.user = p.user
        target.connected = true
        return this.changed(t)
      }
      case 'slot': {
        check(p.user === room.host, 'HOST_ONLY')
        check(room.phase === 'lobby' && !t.source, 'SEATS_LOCKED')
        check(!own?.ready, 'ALREADY_READY')
        const target = slot(room, msg.seat)
        check(target !== own, 'SEAT_OCCUPIED')
        check(
          ['open', 'closed'].includes(msg.controller) || room.bots.includes(msg.controller),
          'UNKNOWN_BOT',
        )
        if (target.user) {
          check(msg.controller !== 'open', 'SEAT_OCCUPIED')
          this.drop(t, target.user)
          delete target.user
          delete target.connected
          delete target.ready
        }
        delete target.closed
        delete target.bot
        if (msg.controller === 'closed') target.closed = true
        else if (msg.controller !== 'open') target.bot = msg.controller
        return this.changed(t, true)
      }
      case 'prepare': {
        check(room.phase === 'lobby' && own, 'SEATS_LOCKED')
        check(msg.revision === room.revision && typeof msg.ready === 'boolean', 'STALE_SETTINGS')
        own.ready = msg.ready
        return this.publish(t)
      }
      case 'start':
        check(room.host === p.user, 'HOST_ONLY')
        return this.start(t)
      case 'confirm': {
        check(room.phase === 'confirming' && own && own.ready, 'NOT_CONFIRMING')
        check(msg.revision === room.revision && typeof msg.accept === 'boolean', 'STALE_SETTINGS')
        if (!msg.accept) return this.changed(t, true)
        own.confirmed = true
        if (room.seats.every((s) => !s.user || s.confirmed)) return this.launch(t)
        return this.publish(t)
      }
      case 'progress': {
        const member = own ?? viewer!
        check(game && msg.room === room.id && member.progress !== 100, 'NOT_LOADING')
        member.progress = Math.max(member.progress ?? 0, integer(msg.progress, 'progress', 0, 99))
        return this.publish(t)
      }
      case 'focus': {
        check(
          game && msg.room === room.id && (viewer || own?.defeated) && (own ?? viewer)?.progress === 100,
          'FORBIDDEN_SEAT',
        )
        return this.bind(t, p, true, integer(msg.player, 'focus', 0, room.seats.length))
      }
      case 'ready':
        return this.ready(p, t, msg.room, msg.hash)
      case 'save': {
        check(own && !own.defeated, 'READ_ONLY_SEAT')
        check(game && room.phase === 'playing', 'NOT_PLAYING')
        check(!p.lastSave || Date.now() - p.lastSave >= 3000, 'RATE_LIMIT')
        p.lastSave = Date.now()
        return this.save(t, false)
      }
      case 'input':
      case 'inputs':
      case 'mod': {
        check(msg.room === room.id && room.phase === 'playing' && game && !game.ended, 'NOT_PLAYING')
        check(own && !own.defeated, 'READ_ONLY_SEAT')
        let intents
        if (msg.type === 'mod') {
          const input = t.setup.enabled.includes(msg.mod) && this.content.extension(msg.mod)?.input
          check(input, 'UNKNOWN_MOD_PROTOCOL')
          intents = [input(msg.data)]
        } else intents = msg.type === 'inputs' ? msg.intents : [msg.intent]
        // Reject the entire malformed envelope before the first submit.
        for (const intent of intents) {
          check(
            record(intent) && typeof intent.type === 'string' && record(intent.payload),
            'INVALID_INPUT',
          )
        }
        const submitted =
          intents.length === 1 ? game.send(own.player, intents[0]!) : game.sendBatch(own.player, intents)
        check(submitted, 'READ_ONLY_SEAT')
        return
      }
      default:
        throw Error('UNKNOWN_MESSAGE')
    }
  }
  private cursor = 0
  poll(now = performance.now()) {
    const start = performance.now()
    const tables = [...this.tables.values()]
    let next = now + 10
    for (let count = 0; count < tables.length; count++) {
      const t = tables[this.cursor % tables.length]!
      this.cursor = (this.cursor + 1) % tables.length
      if (t.worker) continue
      try {
        if (t.deadline && Date.now() > t.deadline) {
          this.remove(t, 'TIMEOUT')
          continue
        }
        if (t.room.phase !== 'playing') continue
        if (now < t.next) {
          next = Math.min(next, t.next)
          continue
        }
        const game = t.game!
        // Spend at most one slow tick per turn, rotating through busy rooms.
        // Cheap ticks can catch up within the 16-notice delivery limit.
        const due = Math.min(7, 1 + Math.floor(((now - t.next) * t.rate) / 1000))
        let ticks = 0
        do {
          game.advance()
          ticks++
        } while (ticks < due && !game.ended && performance.now() - start < 8)
        t.next = Math.max(now - 100, t.next + (ticks * 1000) / t.rate)
        next = Math.min(next, t.next)
        queueMicrotask(() => {
          if (!this.tables.has(t.room.id)) return
          try {
            for (const sub of t.streams.values()) sub.flush()
            this.defeats(t)
            if (game.ended) this.finish(t)
            else if (game.nextTick - t.checkpoint >= Math.max(1800, 60 * t.rate)) this.save(t, true)
          } catch (e) {
            this.failed(t, e)
          }
        })
        if (performance.now() - start >= 8) return 0
      } catch (e) {
        this.failed(t, e)
      }
    }
    return next - now - (performance.now() - start)
  }
  private failed(t: Table, e: unknown) {
    console.error('Room failed', t.room.id, e)
    if (this.tables.has(t.room.id))
      try {
        this.remove(t, 'SERVER_ERROR')
      } catch (err) {
        console.error(err)
      }
  }
  async workerUsage() {
    const samples = await Promise.all([...this.workers].map((worker) => worker.usage()))
    return samples.filter((s) => s !== undefined)
  }
  async close() {
    for (const table of this.tables.values())
      try {
        if (!table.worker) this.remove(table, 'SERVER_CLOSED')
      } catch (e) {
        console.error(e)
      }
    if (this.listTimer) clearTimeout(this.listTimer)
    delete this.listTimer
    this.pendingLists.clear()
    this.users.clear()
    await Promise.all([...this.workers].map((worker) => worker.close()))
  }
}
