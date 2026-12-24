import { createRequire } from 'node:module'
import { existsSync, readFileSync, readdirSync, lstatSync } from 'node:fs'
import { resolve } from 'node:path'
import { createHash } from 'node:crypto'
import { gunzipSync } from 'node:zlib'
import { manifest, botTypes, modMapCache } from '@ra2remake/engine/apps/headless/content.js'
import {
  scope,
  scanPackages,
  missingDependencies,
  packageFile,
  type Candidate,
} from '@ra2remake/engine/apps/headless/packages.js'
import { check, identifier, integer, record } from '@ra2remake/engine/packages/contracts/data.js'
import { validatePack, type Pack } from '@ra2remake/engine/packages/content/index.js'
import type { BotType, MapEntry } from '@ra2remake/engine/apps/bridge.js'
import { modRef, type NetworkMod, type CreateRoom } from '@ra2remake/engine/apps/network.js'

const load = createRequire(import.meta.url)
type Installed = { pack: Pack; pkg: Candidate; extension?: NetworkMod }
type GameMap = MapEntry & { checksum: string }
const hex = /^[a-f0-9]{64}$/
// Raw .map/.mpr/.yrm files can be converted by the import tool before
// deployment. Only trust the cached logic while its original is still in
// this installed MOD and has the same hash. A prior import alone is insufficient.
function convertedMaps(root: string, pkg: Candidate, owner: string, warnings: string[]) {
  const folder = resolve(pkg.dir, 'maps')
  const cache = resolve(modMapCache(root, owner), 'maps')
  const index = resolve(cache, 'index.json')
  if (!existsSync(index) || !existsSync(folder)) return []
  const result: { entry: GameMap; file: string }[] = []
  try {
    const archived = new Set(Array.isArray(pkg.indexedSources) ? pkg.indexedSources : [])
    const entries: GameMap[] = JSON.parse(readFileSync(index, 'utf8'))
    const byHash = new Map(
      entries
        .filter(
          (m) =>
            m.sourcePack === owner &&
            !m.userMap &&
            !archived.has(m.hash) &&
            hex.test(m.hash) &&
            hex.test(m.checksum),
        )
        .map((m) => [m.hash, m]),
    )
    if (!byHash.size) return []
    for (const path of readdirSync(folder, { recursive: true, withFileTypes: true })) {
      if (!path.isFile() || !/[.](map|mpr|yrm)$/i.test(path.name)) continue
      const source = resolve(path.parentPath, path.name)
      if (lstatSync(source).size > 16 * 1024 * 1024) continue
      const hash = createHash('sha256').update(readFileSync(source)).digest('hex')
      const entry = byHash.get(hash)
      const file = resolve(cache, hash + '.json.gz')
      if (entry && entry.name === path.name.slice(0, -4).slice(0, 192) && existsSync(file)) {
        byHash.delete(hash)
        result.push({ entry, file })
      }
    }
  } catch {
    warnings.push(owner + ' INVALID_MAP_CACHE')
  }
  return result
}
export interface ContentOptions {
  root: string
  assets?: string
  packages?: ReadonlyMap<string, Candidate>
}
// Workers must load the same installed packages. Never transfer executable
// hooks or accept package locations from a client.
const sources = new WeakMap<object, ContentOptions>()
export const sourceOf = (content: Content) => sources.get(content)
export function serverContent(options: ContentOptions) {
  const packages = options.packages ?? scanPackages(options.root)
  const developer = [...packages.values()].some((p) => p.local && p.name !== scope + 'server')
  const mods = new Map<string, Installed>()
  const maps = new Map<string, { entry: GameMap; file: string }[]>()
  const bots: BotType[] = []
  const warnings: string[] = []
  const assets = options.assets ?? process.env.RTS_ASSETS ?? resolve(options.root, 'assets')
  for (const pkg of packages.values()) {
    const folder = pkg.name.slice(scope.length)
    try {
      const pack =
        manifest(pkg.dir, 'simulation') ??
        manifest(pkg.dir, 'mod') ??
        (pkg.mod as Pack | undefined) ??
        manifest(pkg.dir, 'presentation')
      if (!pack) continue
      validatePack(pack)
      check(pack.id !== 'user', 'INVALID_MOD_ID')
      check(!mods.has(pack.id), 'DUPLICATE_ID')
      const missing = missingDependencies(pkg, packages)
      check(!missing.length, 'DEPENDENCY_MISSING ' + missing.join(', '))
      let extension: NetworkMod | undefined
      if (pkg.network !== undefined) {
        const file = packageFile(pkg.name + '/network.js', packages)
        check(file, 'MISSING_NETWORK_MODULE')
        extension = load(file).network
        check(
          extension && extension.version === integer(pkg.network, 'network', 1),
          'INVALID_NETWORK_MODULE',
        )
      }
      const index = resolve(pkg.dir, 'maps/index.json')
      const entries: GameMap[] = existsSync(index) ? JSON.parse(readFileSync(index, 'utf8')) : []
      for (const entry of entries)
        check(
          hex.test(entry.hash) &&
            hex.test(entry.checksum) &&
            entry.sourcePack === pack.id &&
            !entry.userMap &&
            entry.sourcePack !== 'user',
          'INVALID_MAP_INDEX',
        )
      mods.set(pack.id, { pkg, pack, ...(extension ? { extension } : {}) })
      bots.push(...botTypes(pack.id, folder, packages))
      const add = (entry: GameMap, file: string) => {
        const providers = maps.get(entry.hash) ?? []
        if (!providers.some((p) => p.entry.sourcePack === entry.sourcePack))
          providers.push({ entry, file })
        maps.set(entry.hash, providers)
      }
      for (const entry of entries) {
        const file = entry.hash + '.json.gz'
        const stock = resolve(assets, folder, 'logic', file)
        const path = existsSync(stock) ? stock : resolve(pkg.dir, 'maps', file)
        if (existsSync(path)) add(entry, path)
      }
      for (const { entry, file } of convertedMaps(options.root, pkg, pack.id, warnings)) add(entry, file)
    } catch (error) {
      warnings.push(folder + ' ' + (error instanceof Error ? error.message : 'INVALID_PACKAGE'))
    }
  }
  // Local administrator-installed maps only. Never accept paths or map bytes from peers.
  const library = resolve(process.env.RTS_USER_DATA ?? resolve(options.root, '.local'), 'library/maps')
  const userIndex = resolve(library, 'index.json')
  if (existsSync(userIndex))
    try {
      const rows: GameMap[] = JSON.parse(readFileSync(userIndex, 'utf8'))
      for (const entry of rows) {
        if (
          !entry ||
          entry.sourcePack !== 'user' ||
          !hex.test(entry.hash) ||
          !hex.test(entry.checksum) ||
          maps.has(entry.hash)
        )
          continue
        const file = resolve(library, entry.hash + '.json.gz')
        if (existsSync(file)) maps.set(entry.hash, [{ entry, file }])
      }
    } catch {
      warnings.push('INVALID_USER_MAP_INDEX')
    }
  const refs = [...mods.values()].map(({ pack, pkg }) => modRef(pack, pkg.network))
  const loadBot = (folder: string) => {
    const path = packageFile(scope + folder + '/bots.js', packages)
    return path ? load(path) : undefined
  }
  const content = {
    developer,
    warnings,
    mods: refs,
    maps: [...maps.keys()],
    bots,
    extension: (id: string) => mods.get(id)?.extension,
    lobby: (hash: string) => maps.get(hash)?.[0]?.entry.lobby,
    capacity: (hash: string) => maps.get(hash)?.[0]?.entry.players ?? 0,
    driver: (setup: CreateRoom) =>
      setup.enabled.map((id) => mods.get(id)?.extension).find((ext) => ext?.prepare),
    prepare(setup: CreateRoom) {
      const active = setup.enabled.map((id) => {
        const mod = mods.get(identifier(id))
        check(mod, 'UNKNOWN_MOD')
        return mod
      })
      const providers = maps.get(setup.map)
      const map = providers?.find(
        (p) => p.entry.sourcePack === 'user' || setup.enabled.includes(p.entry.sourcePack!),
      )
      check(map, 'MAP_NOT_AVAILABLE')
      const drivers = active.flatMap((p) => (p.extension?.prepare ? [p.extension.prepare] : []))
      check(drivers.length === 1, 'MISSING_OR_CONFLICTING_RULES')
      for (const id of Object.keys(setup.settings))
        check(
          setup.enabled.includes(id) && mods.get(id)?.extension && record(setup.settings[id]),
          'UNKNOWN_MOD_PROTOCOL',
        )
      const bytes = readFileSync(map.file)
      check(
        createHash('sha256').update(bytes).digest('hex') === map.entry.checksum,
        'MAP_DIGEST_MISMATCH',
      )
      const field = JSON.parse(gunzipSync(bytes, { maxOutputLength: 64 * 1024 * 1024 }).toString())
      return drivers[0]!({
        setup,
        entry: map.entry,
        field,
        packs: active.map((p) => p.pack),
        bots: bots.filter((bot) => setup.enabled.includes(bot.owner)),
        loadBot,
      })
    },
  }
  sources.set(content, { root: options.root, assets, packages })
  return content
}
export type Content = ReturnType<typeof serverContent>
