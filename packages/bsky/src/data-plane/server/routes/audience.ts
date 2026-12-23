import type { ServiceImpl } from '@connectrpc/connect'
import { type RawBuilder, type Selectable, sql } from 'kysely'
import {
  LISTS,
  MUTUALS,
} from '../../../api/community/blacksky/audience/space.js'
import type { Service } from '../../../proto/bsky_connect.js'
import {
  blocks,
  boundDid,
  isCloseFriend,
  mayAccess,
  sharedWith,
  spaceOf,
} from '../audience-access.js'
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

type AppsRule = { uri: string; json: string }

// The rule an account keeps in each of its audience spaces.
const appsRulesOf = (owner: RawBuilder<unknown>) => sql<AppsRule[] | null>`(
  select json_agg(json_build_object('uri', r.uri, 'json', r.json))
  from audience_space o
  join space_record r
    on r.uri = o.uri || '/' || o.did || ${`/${APPS_COLLECTION}/self`}
  where o.did = ${owner} and o.active is true)`

const datedAt = (rule: AppsRule): number => {
  try {
    const at = Date.parse(JSON.parse(rule.json)?.createdAt)
    return Number.isNaN(at) ? -Infinity : at
  } catch {
    return -Infinity
  }
}

/**
 * One rule covers every audience an account shares with: the one it dated
 * last. The time a copy was stored does not count, since an old copy can be
 * stored again.
 */
export const newestAppsRule = (rules: AppsRule[] | null): string => {
  let newest: AppsRule | undefined
  let newestAt = -Infinity
  for (const rule of rules ?? []) {
    const at = datedAt(rule)
    if (
      !newest ||
      at > newestAt ||
      (at === newestAt && rule.uri > newest.uri)
    ) {
      newest = rule
      newestAt = at
    }
  }
  return newest?.json ?? ''
}

// The entries of `did` in the lists it keeps now.
const listed = (did: string) => sql`space_close_friend cf
  join audience_space ls on ls.uri = cf."spaceUri" and ls.active is true
    and ls.audience = ${sql.lit(LISTS)} and ls.did = cf.creator
  where cf.creator = ${did}`

const hasLeft = (ownerDid: string, did: RawBuilder<unknown>) =>
  sql<boolean>`exists (
    select 1 from audience_left lf
    where lf."ownerDid" = ${ownerDid} and lf.did = ${did})`

const hex = (text: string) => Buffer.from(text).toString('hex')
const unhex = (text: string) => Buffer.from(text, 'hex').toString()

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
      .where(mayAccess(spaceOf('audience_space'), boundDid(viewerDid)))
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
            and ${mayAccess(spaceOf('s'), sql.ref('pair.did'))})`.as('allowed'),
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
        's.audience as audience',
        mayAccess(spaceOf('s'), boundDid(repo)).as('mayAccess'),
        sql<boolean>`exists (
          select 1 from audience_writer w
          where w."spaceUri" = s.uri and w.did = ${repo})`.as('wasWriter'),
        blocks(sql.ref('s.did'), boundDid(modDid)).as('ownerBlocksMod'),
        appsRulesOf(sql.ref('s.did')).as('appsRules'),
      ])
      .executeTakeFirst()
    if (!facts) {
      return { registered: false }
    }
    return {
      registered: true,
      active: facts.active,
      audience: facts.audience,
      ownerDid: facts.ownerDid,
      mayAccess: !!facts.mayAccess,
      wasWriter: facts.wasWriter,
      ownerBlocksMod: !!facts.ownerBlocksMod,
      appsJson: newestAppsRule(facts.appsRules),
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
        appsRulesOf(sql.ref('s.did')).as('appsRules'),
      ])
      .orderBy('r.clientId')
      .orderBy('r.spaceUri')
      .execute()
    return {
      apps: rows.map((row) => ({
        clientId: row.clientId,
        allowedAt: row.allowedAt ?? '',
        appsJson: newestAppsRule(row.appsRules),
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
        .where(
          mayAccess(
            sharedWith(MUTUALS, boundDid(did)),
            sql.ref('follow.subjectDid'),
          ),
        )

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
      .innerJoin('audience_space', 'audience_space.uri', 'space_post.spaceUri')
      .select('space_post.quoteUri')
      .where('space_post.uri', '=', postUri)
      .where('audience_space.audience', '=', MUTUALS)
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

  async setAudienceLeft(req) {
    const { did, ownerDid, left } = req
    if (!did || !ownerDid || did === ownerDid) return {}
    if (left) {
      // Only an account that exists can be left, so the rows have a bound.
      await db.db
        .insertInto('audience_left')
        .columns(['ownerDid', 'did', 'createdAt'])
        .expression((eb) =>
          eb
            .selectFrom('actor')
            .where('actor.did', '=', ownerDid)
            .select([
              'actor.did as ownerDid',
              sql<string>`${did}`.as('did'),
              sql<string>`${new Date().toISOString()}`.as('createdAt'),
            ]),
        )
        .onConflict((oc) => oc.doNothing())
        .execute()
    } else {
      await db.db
        .deleteFrom('audience_left')
        .where('ownerDid', '=', ownerDid)
        .where('did', '=', did)
        .execute()
    }
    return {}
  },

  async getAudienceLeft(req) {
    const limit = Math.min(req.limit || DEFAULT_APPS_PAGE, MAX_APPS_PAGE)
    let page = db.db
      .selectFrom('audience_left')
      .select(['ownerDid', 'createdAt'])
      .where('did', '=', req.did)
      .orderBy('createdAt', 'desc')
      .orderBy('ownerDid', 'desc')
      .limit(limit + 1)
    if (req.cursor) {
      const [at, owner = ''] = req.cursor.split('/')
      page = page.where(
        sql<boolean>`("createdAt", "ownerDid") < (${at}, ${unhex(owner)})`,
      )
    }
    const rows = await page.execute()
    const shown = rows.slice(0, limit)
    const last = shown.at(-1)
    return {
      dids: shown.map((row) => row.ownerDid),
      cursor:
        rows.length > limit && last
          ? `${last.createdAt}/${hex(last.ownerDid)}`
          : undefined,
    }
  },

  async getAudienceCloseFriends(req) {
    const { did, limit, cursor, query } = req
    const { ref } = db.db.dynamic
    const subject = sql.ref('follow.subjectDid')
    let page = db.db
      .selectFrom('follow')
      .where('follow.creator', '=', did)
      .where(mayAccess(sharedWith(MUTUALS, boundDid(did)), subject))
      // One who left cannot be chosen, so they are not offered.
      .where(sql<boolean>`not ${hasLeft(did, subject)}`)
      .select([
        'follow.subjectDid as did',
        'follow.cid as cid',
        'follow.sortAt as sortAt',
        isCloseFriend(boundDid(did), subject).as('closeFriend'),
        sql<string | null>`(
          select min(cf.uri) from ${listed(did)}
            and cf."subjectDid" = follow."subjectDid")`.as('record'),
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
    const count =
      cursor || query
        ? undefined
        : await sql<{ records: number }>`
            select count(*)::int as records from ${listed(did)}
          `
            .execute(db.db)
            .then((res) => res.rows[0].records)
    return {
      mutuals: items.map((row) => ({
        did: row.did,
        closeFriend: !!row.closeFriend,
        record: row.record ?? '',
      })),
      cursor: next,
      count,
    }
  },
})
