import { type Kysely, sql } from 'kysely'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { TestNetwork } from '@atproto/dev-env'
import type { Database } from '../../src/data-plane/server/db/index.js'
import {
  down,
  up,
} from '../../src/data-plane/server/db/migrations/20261217T120000000Z-add-space-records.js'
import * as sortIndex from '../../src/data-plane/server/db/migrations/20261222T120000000Z-space-engagement-sort-index.js'

const NEW_TABLES = [
  'audience_app_request',
  'audience_space',
  'audience_writer',
  'detached_quote',
  'space_label',
  'space_like',
  'space_post',
  'space_record',
  'space_repost',
  'space_takedown',
]

describe('space tables migration', () => {
  let network: TestNetwork
  let db: Database

  beforeAll(async () => {
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_space_tables_migration',
    })
    db = network.bsky.db
    await network.bsky.sub.stop()
  })

  afterAll(async () => network?.close())

  const describeSchema = async (db: Kysely<unknown>) => {
    const columns = await sql<{ table: string; definition: string }>`
      SELECT table_name AS table,
        concat_ws(' ', column_name, udt_name, is_nullable, column_default) AS definition
      FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND table_name NOT LIKE 'kysely%'
      ORDER BY table_name, column_name
    `.execute(db)
    const indexes = await sql<{ table: string; definition: string }>`
      SELECT tablename AS table, indexdef AS definition
      FROM pg_indexes
      WHERE schemaname = current_schema()
        AND tablename NOT LIKE 'kysely%'
      ORDER BY tablename, indexname
    `.execute(db)
    return [...columns.rows, ...indexes.rows]
  }

  it('only adds the new tables, and removes only them.', async () => {
    const isNew = ({ table }: { table: string }) => NEW_TABLES.includes(table)
    const undo = new Error('undo')
    // Never committed: parallel suites list every table in this database, and
    // fail if one is dropped while they do.
    const run = db.db.transaction().execute(async (trx) => {
      const tx = trx as unknown as Kysely<unknown>
      const after = await describeSchema(tx)
      await sortIndex.down(tx)
      const between = await describeSchema(tx)
      expect(between).not.toEqual(after)
      await down(tx)
      const before = await describeSchema(tx)
      expect(before.filter(isNew)).toEqual([])
      expect(after.filter((row) => !isNew(row))).toEqual(before)
      expect([...new Set(after.filter(isNew).map((row) => row.table))]).toEqual(
        NEW_TABLES,
      )
      await up(tx)
      expect(await describeSchema(tx)).toEqual(between)
      await sortIndex.up(tx)
      expect(await describeSchema(tx)).toEqual(after)
      throw undo
    })
    await expect(run).rejects.toBe(undo)
  })

  it('allows one active space per person and audience.', async () => {
    const now = new Date().toISOString()
    const space = (skey: string, active: boolean) => ({
      uri: `at:space/did:example:alice/community.blacksky.audience/${skey}`,
      did: 'did:example:alice',
      audience: 'mutuals',
      managingApp: 'did:web:appview.example#blacksky_audience',
      active,
      createdAt: now,
      updatedAt: now,
    })
    const insert = (row: ReturnType<typeof space>) =>
      db.db.insertInto('audience_space').values(row).execute()

    await insert(space('mutuals', false))
    await insert(space('mutuals-3mzaaaaaaaa2a', true))
    await expect(insert(space('mutuals-3mzaaaaaaaa2b', true))).rejects.toThrow(
      'audience_space_did_audience_active_idx',
    )
  })

  it('sorts a post by the earlier of its created and indexed times.', async () => {
    const post = (uri: string, createdAt: string) => ({
      uri,
      cid: 'cid',
      spaceUri:
        'at:space/did:example:alice/community.blacksky.audience/mutuals',
      creator: 'did:example:alice',
      createdAt,
      indexedAt: '2026-12-17T00:00:00.000Z',
    })
    await db.db
      .insertInto('space_post')
      .values([
        post('past', '2026-12-16T00:00:00.000Z'),
        post('future', '2027-01-01T00:00:00.000Z'),
      ])
      .execute()
    const rows = await db.db
      .selectFrom('space_post')
      .select(['uri', 'sortAt'])
      .orderBy('sortAt')
      .execute()
    expect(rows).toEqual([
      { uri: 'past', sortAt: '2026-12-16T00:00:00.000Z' },
      { uri: 'future', sortAt: '2026-12-17T00:00:00.000Z' },
    ])
  })
})
