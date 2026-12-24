import sqlite from 'node-sqlite3-wasm'
import { dirname } from 'node:path'
import { mkdirSync } from 'node:fs'
import { gzipSync, gunzipSync } from 'node:zlib'
import { check } from '@ra2remake/engine/packages/contracts/data.js'
import { MAX_FILE_BYTES, readRecord, type Archive } from '@ra2remake/engine/apps/records.js'
import type { ArchiveEntry, Room, CreateRoom } from '@ra2remake/engine/apps/network.js'

export type StoredRoom = { setup: CreateRoom; seats: Room['seats']; mods: Room['mods'] }

// Files are stored once, and membership (including the original seat) is
// recorded separately. No path or database key comes from a username.
export class Library {
  private readonly db: sqlite.Database
  constructor(file: string) {
    if (file !== ':memory:') mkdirSync(dirname(file), { recursive: true })
    this.db = new sqlite.Database(file)
    this.db.exec(`
      PRAGMA foreign_keys=ON;
      CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY, last_seen INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS matches(id TEXT PRIMARY KEY,room TEXT NOT NULL,map TEXT NOT NULL,
        config TEXT NOT NULL,started INTEGER NOT NULL,ended INTEGER,outcome TEXT);
      CREATE TABLE IF NOT EXISTS players(match TEXT NOT NULL REFERENCES matches(id),name TEXT NOT NULL REFERENCES users(name),
        seat INTEGER NOT NULL, PRIMARY KEY(match,name));
      CREATE INDEX IF NOT EXISTS by_user ON players(name,match);
      CREATE TABLE IF NOT EXISTS files(id INTEGER PRIMARY KEY,match TEXT NOT NULL REFERENCES matches(id),
        kind TEXT NOT NULL, tick INTEGER NOT NULL,time INTEGER NOT NULL,automatic INTEGER NOT NULL, data BLOB NOT NULL);
      CREATE TABLE IF NOT EXISTS published(file INTEGER PRIMARY KEY REFERENCES files(id) ON DELETE CASCADE);
      CREATE UNIQUE INDEX IF NOT EXISTS latest ON files(match,kind) WHERE automatic=1;
    `)
  }
  login(name: string) {
    this.db.run(
      'INSERT INTO users VALUES(?,?) ON CONFLICT(name) DO UPDATE SET last_seen=excluded.last_seen',
      [name, Date.now()],
    )
  }
  private transaction<T>(work: () => T) {
    this.db.exec('BEGIN IMMEDIATE')
    try {
      const result = work()
      this.db.exec('COMMIT')
      return result
    } catch (e) {
      this.db.exec('ROLLBACK')
      throw e
    }
  }
  start(room: Room, setup: CreateRoom) {
    const config: StoredRoom = { setup, seats: room.seats, mods: room.mods }
    this.transaction(() => {
      this.db.run('INSERT INTO matches(id,room,map,config,started) VALUES(?,?,?,?,?)', [
        room.id,
        room.name,
        room.launch.map.title,
        JSON.stringify(config),
        Date.now(),
      ])
      for (const seat of room.seats)
        if (seat.user) this.db.run('INSERT INTO players VALUES(?,?,?)', [room.id, seat.user, seat.player])
    })
  }
  // Dedicated room processes already send the gzip blob. Inline rooms
  // pass the original archive, using the same on-disk representation.
  save(room: Room, tick: number, file: string | Buffer, kind: Archive['kind'], automatic: boolean) {
    const time = Date.now()
    const data = typeof file === 'string' ? gzipSync(file, { level: 2 }) : file
    const id = this.transaction(() => {
      if (automatic)
        this.db.run('DELETE FROM files WHERE match=? AND kind=? AND automatic=1', [room.id, kind])
      const file = Number(
        this.db.run('INSERT INTO files(match,kind,tick,time,automatic,data) VALUES(?,?,?,?,?,?)', [
          room.id,
          kind,
          tick,
          time,
          automatic ? 1 : 0,
          data,
        ]).lastInsertRowid,
      )
      if (kind === 'replay' && room.policies.publicReplay)
        this.db.run('INSERT INTO published VALUES(?)', [file])
      return file
    })
    return { id, kind, room: room.name, map: room.launch.map.title, tick, time, automatic }
  }
  finish(room: Room, outcome: unknown) {
    this.db.run('UPDATE matches SET ended=?,outcome=? WHERE id=?', [
      Date.now(),
      JSON.stringify(outcome),
      room.id,
    ])
  }
  history(user: string): ArchiveEntry[] {
    return this.db
      .all(
        `SELECT f.id,f.kind,f.tick,f.time,f.automatic,m.room,m.map
      FROM players p JOIN matches m ON m.id=p.match JOIN files f ON f.match=m.id
      WHERE p.name=? ORDER BY f.time DESC,f.id DESC LIMIT 100`,
        [user],
      )
      .map((row) => ({
        id: Number(row.id),
        tick: Number(row.tick),
        time: Number(row.time),
        automatic: !!row.automatic,
        kind: row.kind === 'save' ? 'save' : 'replay',
        room: String(row.room),
        map: String(row.map),
      }))
  }
  search(query: string, offset: number) {
    const rows = this.db.all(
      `SELECT f.id,f.tick,f.time,m.room,m.map,
      (SELECT json_group_array(p.name) FROM players p WHERE p.match=m.id) AS names
      FROM published x JOIN files f ON x.file=f.id JOIN matches m ON f.match=m.id
      WHERE instr(lower(m.room),lower(?)) OR instr(lower(m.map),lower(?)) OR EXISTS(
        SELECT 1 FROM players p WHERE p.match=m.id AND instr(lower(p.name),lower(?)))
      ORDER BY f.time DESC,f.id DESC LIMIT 26 OFFSET ?`,
      [query, query, query, offset],
    )
    const entries: ArchiveEntry[] = rows.slice(0, 25).map((row) => ({
      id: Number(row.id),
      tick: Number(row.tick),
      time: Number(row.time),
      automatic: true,
      kind: 'replay',
      room: String(row.room),
      map: String(row.map),
      players: JSON.parse(String(row.names)),
    }))
    return { entries, more: rows.length > 25, query, offset }
  }
  read(user: string, id: number, kind: Archive['kind']) {
    const row = this.db.get(
      `SELECT f.data,m.config FROM files f JOIN matches m ON m.id=f.match
      LEFT JOIN players p ON p.match=f.match AND p.name=? LEFT JOIN published x ON x.file=f.id WHERE f.id=? AND f.kind=? AND (p.name IS NOT NULL OR x.file IS NOT NULL)`,
      [user, id, kind],
    )
    check(row && row.data instanceof Uint8Array && typeof row.config === 'string', 'FILE_NOT_FOUND')
    const text = gunzipSync(row.data, { maxOutputLength: MAX_FILE_BYTES }).toString()
    const archive = readRecord(text)
    check(archive.kind === kind, 'INVALID_ARCHIVE')
    return { text, archive, config: JSON.parse(row.config) as StoredRoom }
  }
  close() {
    this.db.close()
  }
}
