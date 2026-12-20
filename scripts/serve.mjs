import { resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { base, root, installedOnly, nodes, findEngine } from './runtime.mjs'

const engine = findEngine()
if (!engine) throw Error('Missing @ra2remake/engine')
const registry = await import(pathToFileURL(resolve(engine, 'dist/apps/headless/packages.js')).href)
const packages = registry.scanPackages(root, { base, extraNodes: [...nodes], installedOnly })
registry.registerPackages(packages)
const { startServer, serverContent } = await import('../dist/index.js')
const content = serverContent({ root, packages })
for (const warning of content.warnings) console.warn(warning)
export const server = await startServer({ root, content })
console.log(
  'RTS Server',
  server.url,
  content.developer ? 'workspace' : 'npm',
  content.mods.length,
  'MODs',
  content.maps.length,
  'maps',
  server.dbPath,
)
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => void server.close())
