import { existsSync, readFileSync, readdirSync } from 'node:fs'
import { resolve, delimiter } from 'node:path'
import { fileURLToPath } from 'node:url'
import { createRequire } from 'node:module'
import { execFileSync } from 'node:child_process'

export const base = fileURLToPath(new URL('../', import.meta.url))
const installed = base.replaceAll('\\', '/').includes('/node_modules/')
export const installedOnly = installed && !process.env.RA2REMAKE_ROOT
export const root = resolve(
  process.env.RA2REMAKE_ROOT ?? (installed ? process.cwd() : resolve(base, '..')),
)
export const nodes = new Set((process.env.NODE_PATH ?? '').split(delimiter).filter(Boolean))
const name = '@ra2remake/engine'
const require = createRequire(import.meta.url)

function npm(args, cwd = base, capture = false) {
  const options = { cwd, stdio: capture ? 'pipe' : 'inherit', encoding: 'utf8', windowsHide: true }
  const entry =
    process.env.npm_execpath ?? resolve(process.execPath, '../node_modules/npm/bin/npm-cli.js')
  if (existsSync(entry)) return execFileSync(process.execPath, [entry, ...args], options)
  if (process.platform === 'win32') {
    // Pass file: arguments directly to the CLI, including paths containing spaces.
    const path = execFileSync('where.exe', ['npm.cmd'], { encoding: 'utf8', windowsHide: true }).split(
      /\r?\n/,
    )[0]
    return execFileSync(
      process.execPath,
      [resolve(path, '../node_modules/npm/bin/npm-cli.js'), ...args],
      options,
    )
  }
  return execFileSync('npm', args, options)
}

function sibling() {
  if (installedOnly) return
  for (const dir of readdirSync(root, { withFileTypes: true })) {
    if (!dir.isDirectory() || dir.name.startsWith('.') || dir.name === 'node_modules') continue
    const folder = resolve(root, dir.name)
    try {
      if (JSON.parse(readFileSync(resolve(folder, 'package.json'), 'utf8')).name === name) return folder
    } catch {
      /* Other checkouts need not be npm packages. */
    }
  }
}
const local = sibling()
export function findEngine() {
  if (local) return local
  try {
    nodes.add(npm(['root', '-g'], base, true).trim())
  } catch {
    /* npm may not be on PATH in a packaged deployment. */
  }
  return [...(require.resolve.paths(name) ?? []), ...nodes]
    .map((dir) => resolve(dir, name))
    .find((dir) => existsSync(resolve(dir, 'package.json')))
}

function prepare(dir, engine) {
  const pkg = JSON.parse(readFileSync(resolve(dir, 'package.json'), 'utf8'))
  const build = existsSync(resolve(dir, 'tsconfig.json'))
  const deps = { ...pkg.dependencies, ...(build ? pkg.devDependencies : {}) }
  const resolver = createRequire(resolve(dir, 'package.json'))
  const missing = Object.keys(deps).some((dep) => {
    if (!build && dep === name && engine) return false
    return !resolver.resolve.paths(dep)?.some((path) => existsSync(resolve(path, dep, 'package.json')))
  })
  if (missing)
    npm(
      [
        'install',
        '--no-save',
        '--prefer-offline',
        '--no-audit',
        '--no-fund',
        ...(build ? ['--include=dev'] : []),
        ...(engine ? ['file:' + engine] : []),
      ],
      dir,
    )
  if (build) npm(['run', 'build'], dir)
}
export function prepareStandalone() {
  // npm must use the same engine as the host, even when the private package
  // has not been published to a registry.
  const engine = findEngine()
  if (local) prepare(local)
  prepare(base, engine)
}
