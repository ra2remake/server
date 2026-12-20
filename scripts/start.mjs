import { existsSync } from 'node:fs'
import { resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

const base = fileURLToPath(new URL('../', import.meta.url))
const workspace = resolve(base, '../scripts/server.mjs')
if (existsSync(resolve(base, '../repositories.json')) && existsSync(workspace)) {
  await import(pathToFileURL(workspace).href)
} else {
  const { prepareStandalone } = await import('./runtime.mjs')
  prepareStandalone()
  await import('./serve.mjs')
}
