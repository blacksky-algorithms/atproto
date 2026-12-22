import type { ServiceImpl } from '@connectrpc/connect'
import { type Selectable, sql } from 'kysely'
import type { Service } from '../../../proto/bsky_connect.js'
import { blocks, boundDid, mayAccess } from '../audience-access.js'
import type { Database } from '../db/index.js'
import { TimeCidKeyset, paginate } from '../db/pagination.js'
import type { AudienceSpace } from '../db/tables/audience.js'
import { valuesList } from '../db/util.js'

const APPS_COLLECTION = 'community.blacksky.audience.apps'
const MAX_SPACES_PAGE = 1000
const DEFAULT_SPACES_PAGE = 500
const APP_REQUEST_REFRESH_MS = 60 * 60 * 1000
const MAX_APPS_PAGE = 100
const DEFAULT_APPS_PAGE = 50
const MUTUALS_COUNT_TIMEOUT_MS = 1000
const STATEMENT_TIMED_OUT = '57014'

/** What `count` finds within `timeoutMs`, or nothing once that time is up. */
export const countWithin = (
  db: Database,
  timeoutMs: number,
  count: (txn: Database) => Promise<number>,
): Promise<number | undefined> =>
  db.withStatementTimeout(timeoutMs, count).catch((err) => {
    if (err?.code === STATEMENT_TIMED_OUT) return undefined
    throw err
  })

const spaceView = (row: Selectable<AudienceSpace>) => ({
  uri: row.uri,
  did: row.did,
  audience: row.audience,
  managingApp: row.managingApp,
  createdAt: row.createdAt,
})

const containsPattern = (text: string) =>
  `%${text.replace(/[\\%_]/g, (char) => `\\${char}`)}%`

export default (db: Database): Partial<ServiceImpl<typeof Service>> => ({
  async ensureAudienceSpace(req) {
    const { did, uri, audience, managingApp } = req
    const now = new Date().toISOString()
    return db.transaction(async (txn) => {
      await sql`select pg_advisory_xact_lock(hashtext(${`audience_space:${did}`}))`.execute(
        txn.db,
      )
      const existing = await txn.db
        .selectFrom('audience_space')
        .selectAll()
        .where('uri', '=', uri)
        .executeTakeFirst()
      if (existing && !existing.active) {
        return { retired: true }
      }
      if (existing) {
        const updated = await txn.db
          .updateTable('audience_space')
          .set({ managingApp, updatedAt: now })
          .where('uri', '=', uri)
          .returningAll()
          .executeTakeFirstOrThrow()
        return { space: spaceView(updated) }
      }
      // A new key would otherwise leave the takedown behind with the old space.
      const refused = await txn.db
        .selectFrom('audience_space')
        .innerJoin('space_takedown', 'space_takedown.uri', 'audience_space.uri')
        .where('audience_space.did', '=', did)
        .where('audience_space.audience', '=', audience)
        .where('audience_space.active', 'is', true)
        .select('audience_space.uri')
        .executeTakeFirst()
      if (refused) {
        return { takenDown: true }
      }
      await txn.db
        .updateTable('audience_space')
        .set({ active: false, updatedAt: now })
        .where('did', '=', did)
        .where('audience', '=', audience)
        .where('active', 'is', true)
        .execute()
      const created = await txn.db
        .insertInto('audience_space')
        .values({
          uri,
          did,
          audience,
          managingApp,
          createdAt: now,
          updatedAt: now,
        })
        .returningAll()
        .executeTakeFirstOrThrow()
      return { space: spaceView(created), created: true }
    })
  },

  async getAudienceSpace(req) {
    const { did, audience, viewerDid } = req
    const space = await db.db
      .selectFrom('audience_space')
      .selectAll()
      .where('did', '=', did)
      .where('audience', '=', audience)
      // The index on a person's active space is only used when this reads "is true".
      .where('active', 'is', true)
      .where(mayAccess(sql.ref('audience_space.did'), boundDid(viewerDid)))
      .executeTakeFirst()
    return { space: space && spaceView(space) }
  },

  async listAudienceSpaces(req) {
    const limit = Math.min(req.limit || DEFAULT_SPACES_PAGE, MAX_SPACES_PAGE)
    let query = db.db
      .selectFrom('audience_space')
      .select('uri')
      .where('active', '=', true)
      .orderBy('uri')
      .limit(limit + 1)
    if (req.cursor) query = query.where('uri', '>', req.cursor)
    if (req.did) query = query.where('did', '=', req.did)
    const rows = await query.execute()
    const uris = rows.slice(0, limit).map((row) => row.uri)
    return {
      uris,
      cursor: rows.length > limit ? uris.at(-1) : undefined,
    }
  },

  async getAudienceAccess(req) {
    const { pairs } = req
    if (pairs.length === 0) {
      return { allowed: [] }
    }
    const values = valuesList(
      pairs.map(
        (pair, idx) =>
          sql`${idx}::int, ${pair.spaceUri}::varchar, ${pair.did}::varchar`,
      ),
    )
    const rows = await db.db
      .selectFrom(values.as(sql`pair (idx, space, did)`))
      .select([
        sql<number>`pair.idx`.as('idx'),
        sql<boolean>`exists (
          select 1 from audience_space s
          where s.uri = pair.space and s.active
            and ${mayAccess(sql.ref('s.did'), sql.ref('pair.did'))})`.as(
          'allowed',
        ),
      ])
      .execute()
    const allowed = pairs.map(() => false)
    for (const row of rows) allowed[row.idx] = row.allowed
    return { allowed }
  },

  async getAudienceAccessFacts(req) {
    const { spaceUri, repo, modDid } = req
    const facts = await db.db
      .selectFrom('audience_space as s')
      .where('s.uri', '=', spaceUri)
      .select([
        's.did as ownerDid',
        's.active as active',
        mayAccess(sql.ref('s.did'), boundDid(repo)).as('mayAccess'),
        sql<boolean>`exists (
          select 1 from audience_writer w
          where w."spaceUri" = s.uri and w.did = ${repo})`.as('wasWriter'),
        blocks(sql.ref('s.did'), boundDid(modDid)).as('ownerBlocksMod'),
        sql<string | null>`(
          select r.json from space_record r
          where r.uri = s.uri || '/' || s.did || ${`/${APPS_COLLECTION}/self`})`.as(
          'appsJson',
        ),
      ])
      .executeTakeFirst()
    if (!facts) {
      return { registered: false }
    }
    return {
      registered: true,
      active: facts.active,
      ownerDid: facts.ownerDid,
      mayAccess: !!facts.mayAccess,
      wasWriter: facts.wasWriter,
      ownerBlocksMod: !!facts.ownerBlocksMod,
      appsJson: facts.appsJson ?? '',
    }
  },

  async recordAudienceAccess(req) {
    const { spaceUri, writerDid, clientId, clientAllowed } = req
    const now = new Date()
    if (writerDid) {
      await db.db
        .insertInto('audience_writer')
        .values({ spaceUri, did: writerDid, createdAt: now.toISOString() })
        .onConflict((oc) => oc.doNothing())
        .execute()
    }
    if (clientId) {
      const stale = new Date(now.getTime() - APP_REQUEST_REFRESH_MS)
      await db.db
        .insertInto('audience_app_request')
        .values({
          spaceUri,
          clientId,
          allowed: clientAllowed,
          allowedAt: clientAllowed ? now.toISOString() : null,
          firstAskedAt: now.toISOString(),
          lastAskedAt: now.toISOString(),
        })
        .onConflict((oc) =>
          oc
            .columns(['spaceUri', 'clientId'])
            .doUpdateSet({
              allowed: clientAllowed,
              allowedAt: clientAllowed
                ? sql<string>`coalesce(audience_app_request."allowedAt", ${now.toISOString()})`
                : null,
              lastAskedAt: now.toISOString(),
            })
            .where((eb) =>
              eb.or([
                eb('audience_app_request.allowed', '!=', clientAllowed),
                eb(
                  'audience_app_request.lastAskedAt',
                  '<',
                  stale.toISOString(),
                ),
              ]),
            ),
        )
        .execute()
    }
    return {}
  },

  async listAudienceApps(req) {
    const limit = Math.min(req.limit || DEFAULT_APPS_PAGE, MAX_APPS_PAGE)
    const allowed = () =>
      db.db
        .selectFrom('audience_app_request as r')
        .innerJoin('audience_space as s', 's.uri', 'r.spaceUri')
        .where('s.did', '=', req.did)
        .where('s.active', 'is', true)
        .where('r.allowedAt', 'is not', null)
    let page = allowed()
      .select('r.clientId')
      .distinct()
      .orderBy('r.clientId')
      .limit(limit + 1)
    if (req.cursor) page = page.where('r.clientId', '>', req.cursor)
    const ids = (await page.execute()).map((row) => row.clientId)
    const clientIds = ids.slice(0, limit)
    if (clientIds.length === 0) {
      return { apps: [] }
    }
    const rows = await allowed()
      .where('r.clientId', 'in', clientIds)
      .select([
        'r.clientId as clientId',
        'r.allowedAt as allowedAt',
        sql<string | null>`(
          select a.json from space_record a
          where a.uri = s.uri || '/' || s.did || ${`/${APPS_COLLECTION}/self`})`.as(
          'appsJson',
        ),
      ])
      .orderBy('r.clientId')
      .orderBy('r.spaceUri')
      .execute()
    return {
      apps: rows.map((row) => ({
        clientId: row.clientId,
        allowedAt: row.allowedAt ?? '',
        appsJson: row.appsJson ?? '',
      })),
      cursor: ids.length > limit ? clientIds.at(-1) : undefined,
    }
  },

  async getAudienceMutuals(req) {
    const { did, limit, cursor, query } = req
    const { ref } = db.db.dynamic
    const mutuals = (on: Database = db) =>
      on.db
        .selectFrom('follow')
        .where('follow.creator', '=', did)
        .where(mayAccess(boundDid(did), sql.ref('follow.subjectDid')))

    let page = mutuals().select([
      'follow.subjectDid as did',
      'follow.cid as cid',
      'follow.sortAt as sortAt',
    ])
    if (query) {
      const pattern = containsPattern(query)
      page = page.where(sql<boolean>`exists (
        select 1 from actor qa
        left join profile qp
          on qp.uri = 'at://' || qa.did || '/app.bsky.actor.profile/self'
        where qa.did = follow."subjectDid"
          and (qa.handle ilike ${pattern} or qp."displayName" ilike ${pattern}))`)
    }
    const keyset = new TimeCidKeyset(ref('follow.sortAt'), ref('follow.cid'))
    page = paginate(page, { limit, cursor, keyset, tryIndex: true })
    const { items, cursor: next } = keyset.page(await page.execute(), limit)

    // Counting checks every follow, so it is bounded by time, as the known followers query is.
    const count =
      cursor || query
        ? undefined
        : await countWithin(db, MUTUALS_COUNT_TIMEOUT_MS, (txn) =>
            mutuals(txn)
              .select(sql<number>`count(*)::int`.as('mutuals'))
              .executeTakeFirstOrThrow()
              .then((row) => row.mutuals),
          )
    return { dids: items.map((row) => row.did), cursor: next, count }
  },

  async setAudienceQuoteDetached(req) {
    const { did, postUri, detached } = req
    const post = await db.db
      .selectFrom('space_post')
      .select('quoteUri')
      .where('uri', '=', postUri)
      .executeTakeFirst()
    const quoteUri = post?.quoteUri
    if (!quoteUri?.startsWith(`at://${did}/`)) {
      return { found: false }
    }
    if (detached) {
      await db.db
        .insertInto('detached_quote')
        .values({
          postUri,
          quoteUri,
          did,
          createdAt: new Date().toISOString(),
        })
        .onConflict((oc) => oc.doNothing())
        .execute()
    } else {
      await db.db
        .deleteFrom('detached_quote')
        .where('postUri', '=', postUri)
        .where('did', '=', did)
        .execute()
    }
    return { found: true }
  },
})
