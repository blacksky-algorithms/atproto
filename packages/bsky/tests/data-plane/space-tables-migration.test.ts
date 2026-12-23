import { type Kysely, sql } from 'kysely'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { TestNetwork } from '@atproto/dev-env'
import type { Database } from '../../src/data-plane/server/db/index.js'
import {
  down,
  up,
} from '../../src/data-plane/server/db/migrations/20261217T120000000Z-add-space-records.js'
import * as engagementIndexes from '../../src/data-plane/server/db/migrations/20261222T120000000Z-space-engagement-indexes.js'
import * as appAllowedAt from '../../src/data-plane/server/db/migrations/20261222T130000000Z-audience-app-allowed-at.js'
import * as closeFriends from '../../src/data-plane/server/db/migrations/20261223T120000000Z-add-close-friends.js'

const CLOSE_FRIENDS_TABLES = ['audience_left', 'space_close_friend']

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

  const SPACE = 'at:space/did:example:alice/community.blacksky.audience/mutuals'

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
      const latest = await describeSchema(tx)
      const forFriends = ({ table }: { table: string }) =>
        CLOSE_FRIENDS_TABLES.includes(table)
      expect([
        ...new Set(latest.filter(forFriends).map((row) => row.table)),
      ]).toEqual(CLOSE_FRIENDS_TABLES)
      await closeFriends.down(tx)
      const after = await describeSchema(tx)
      expect(after).toEqual(latest.filter((row) => !forFriends(row)))
      await appAllowedAt.down(tx)
      const indexed = await describeSchema(tx)
      expect(indexed).not.toEqual(after)
      await engagementIndexes.down(tx)
      const between = await describeSchema(tx)
      expect(between).not.toEqual(indexed)
      await down(tx)
      const before = await describeSchema(tx)
      expect(before.filter(isNew)).toEqual([])
      expect(after.filter((row) => !isNew(row))).toEqual(before)
      expect([...new Set(after.filter(isNew).map((row) => row.table))]).toEqual(
        NEW_TABLES,
      )
      await up(tx)
      expect(await describeSchema(tx)).toEqual(between)
      await engagementIndexes.up(tx)
      expect(await describeSchema(tx)).toEqual(indexed)
      await appAllowedAt.up(tx)
      expect(await describeSchema(tx)).toEqual(after)
      await closeFriends.up(tx)
      expect(await describeSchema(tx)).toEqual(latest)
      throw undo
    })
    await expect(run).rejects.toBe(undo)
  })

  it('dates an app that may read from when it first asked.', async () => {
    const undo = new Error('undo')
    const asked = (clientId: string, allowed: boolean) => ({
      spaceUri: SPACE,
      clientId,
      allowed,
      firstAskedAt: '2026-12-17T00:00:00.000Z',
      lastAskedAt: '2026-12-20T00:00:00.000Z',
    })
    const run = db.db.transaction().execute(async (trx) => {
      const tx = trx as unknown as Kysely<unknown>
      await appAllowedAt.down(tx)
      for (const row of [asked('allowed', true), asked('refused', false)]) {
        await sql`
          insert into audience_app_request
            ("spaceUri", "clientId", allowed, "firstAskedAt", "lastAskedAt")
          values (${row.spaceUri}, ${row.clientId}, ${row.allowed},
            ${row.firstAskedAt}, ${row.lastAskedAt})
        `.execute(tx)
      }
      await appAllowedAt.up(tx)
      const rows = await trx
        .selectFrom('audience_app_request')
        .select(['clientId', 'allowedAt'])
        .where('spaceUri', '=', SPACE)
        .orderBy('clientId')
        .execute()
      expect(rows).toEqual([
        { clientId: 'allowed', allowedAt: '2026-12-17T00:00:00.000Z' },
        { clientId: 'refused', allowedAt: null },
      ])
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

  const ENGAGEMENT = ['space_like', 'space_repost'] as const

  const engagement = (
    table: (typeof ENGAGEMENT)[number],
    rkey: string,
    creator: string,
  ) => ({
    uri: `${SPACE}/${creator}/${table}/${rkey}`,
    cid: 'cid',
    spaceUri: SPACE,
    creator,
    subject: `${SPACE}/did:example:alice/app.bsky.feed.post/p1`,
    subjectCid: 'cid',
    createdAt: '2026-12-17T00:00:00.000Z',
    indexedAt: '2026-12-17T00:00:00.000Z',
  })

  it('allows one like and one repost per person and subject.', async () => {
    for (const table of ENGAGEMENT) {
      const insert = (rkey: string, creator: string) =>
        db.db
          .insertInto(table)
          .values(engagement(table, rkey, creator))
          .execute()

      await insert('one', 'did:example:bob')
      await insert('one', 'did:example:carol')
      await expect(insert('two', 'did:example:bob')).rejects.toThrow(
        `${table}_unique_subject`,
      )
    }
  })

  it('keeps the smallest of duplicates that were stored before.', async () => {
    const undo = new Error('undo')
    const run = db.db.transaction().execute(async (trx) => {
      const tx = trx as unknown as Kysely<unknown>
      await engagementIndexes.down(tx)
      for (const table of ENGAGEMENT) {
        await trx
          .insertInto(table)
          .values([
            engagement(table, 'a', 'did:example:dan'),
            engagement(table, 'B', 'did:example:dan'),
            engagement(table, 'c', 'did:example:dan'),
            engagement(table, 'a', 'did:example:erin'),
          ])
          .execute()
      }
      await engagementIndexes.up(tx)
      for (const table of ENGAGEMENT) {
        const rows = await trx
          .selectFrom(table)
          .select('uri')
          .where('creator', 'in', ['did:example:dan', 'did:example:erin'])
          .orderBy('creator')
          .execute()
        expect(rows).toEqual([
          { uri: engagement(table, 'B', 'did:example:dan').uri },
          { uri: engagement(table, 'a', 'did:example:erin').uri },
        ])
      }
      throw undo
    })
    await expect(run).rejects.toBe(undo)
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
