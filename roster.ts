import { defaultColors } from '@ra2remake/engine/apps/bridge.js'
import type {
  CreateRoom,
  Room,
  RoomSeat,
  SeatSettings,
  Policies,
} from '@ra2remake/engine/apps/network.js'
import { check, integer, record, identifier } from '@ra2remake/engine/packages/contracts/data.js'
import type { Content } from './content.js'

export function policies(setup: CreateRoom): Policies {
  const value = setup.policies ?? { spectators: 'follow', defeated: 'team', publicReplay: false }
  check(
    record(value) &&
      ['off', 'follow', 'all'].includes(value.spectators) &&
      ['team', 'all'].includes(value.defeated) &&
      typeof value.publicReplay === 'boolean',
    'INVALID_SETTINGS',
  )
  return { spectators: value.spectators, defeated: value.defeated, publicReplay: value.publicReplay }
}
export const occupied = (s: RoomSeat) => !!(s.user || s.bot)
export const owns = (room: Room, user: string) => room.seats.find((s) => s.user === user && s.connected)
export const slot = (room: Room, n: number) => room.seats[integer(n, 'seat', 1, room.seats.length) - 1]!
export function roster(content: Content, setup: CreateRoom): RoomSeat[] {
  const seats = content.driver(setup)?.roster?.(setup)
  return setup.slots.map((id, i) => ({
    player: i + 1,
    color: setup.colors[i + 1]?.toLowerCase() ?? defaultColors[i + 1]!,
    ...(seats?.[i] ?? { position: i, country: '', team: 0 }),
    ...(id === 'closed' ? { closed: true } : id === 'open' ? {} : { bot: id }),
  }))
}
// Keep physical lobby slots separate from the contiguous simulation army IDs.
export function arrange(content: Content, origin: CreateRoom, seats: RoomSeat[], host: string) {
  const setup = structuredClone(origin)
  setup.seat =
    1 +
    (seats.some((s) => s.user === host)
      ? seats.findIndex((s) => s.user === host)
      : Math.max(
          0,
          seats.findIndex((s) => s.user),
        ))
  setup.slots = seats.map((s) => s.bot ?? (s.closed ? 'closed' : 'open'))
  setup.colors = [origin.colors[0] ?? defaultColors[0]!, ...seats.map((s) => s.color)]
  content.driver(setup)?.arrange?.(setup, seats)
  return setup
}

export function customize(
  content: Content,
  room: Room,
  user: string,
  n: number,
  changes: Partial<SeatSettings>,
) {
  const current = slot(room, n)
  check(
    current.user === user || (room.host === user && !current.user && !current.closed),
    'FORBIDDEN_SEAT',
  )
  check(!owns(room, user)?.ready, 'ALREADY_READY')
  check(
    record(changes) &&
      Object.keys(changes).length > 0 &&
      Object.keys(changes).every((k) => ['country', 'color', 'team', 'position'].includes(k)),
    'INVALID_SETTING',
  )
  const seats = structuredClone(room.seats)
  const next = seats[n - 1]!
  if (changes.country !== undefined)
    next.country = ['?', '?allies', '?soviet'].includes(changes.country)
      ? changes.country
      : identifier(changes.country, 'country')
  if (changes.team !== undefined) {
    const team = integer(changes.team, 'team', -1, 8)
    next.team = team
  }
  if (changes.position !== undefined) {
    const pos = integer(changes.position, 'position', -1, content.capacity(room.launch.map.hash) - 1)
    const other = seats.find((s) => pos >= 0 && s !== next && s.position === pos)
    check(!other || !occupied(other), 'POSITION_CONFLICT')
    if (other) other.position = next.position
    next.position = pos
  }
  if (changes.color !== undefined) {
    check(
      typeof changes.color === 'string' &&
        (changes.color === '?' || /^#[a-f0-9]{6}$/i.test(changes.color)),
      'INVALID_COLORS',
    )
    const color = changes.color.toLowerCase()
    const other = seats.find((s) => color !== '?' && s !== next && s.color === color)
    check(!other || !occupied(other), 'COLOR_CONFLICT')
    if (other) other.color = next.color
    next.color = color
  }
  return seats
}
export function unready(room: Room) {
  room.phase = 'lobby'
  for (const s of room.seats) {
    delete s.ready
    delete s.confirmed
    delete s.progress
  }
}
