import { Timestamp } from '@bufbuild/protobuf'
import type { ServiceImpl } from '@connectrpc/connect'
import { sql } from 'kysely'
import * as ui8 from 'uint8arrays'
import { keyBy } from '@atproto/common'
import { app } from '../../../lexicons/index.js'
import type { Service } from '../../../proto/bsky_connect.js'
import {
  AudienceRecord,
  PostRecordMeta,
  Record,
} from '../../../proto/bsky_pb.js'
import {
  READABLE,
  boundDid,
  mayAccess,
  mayOpenAsQuoted,
  maySee,
  takenDown,
} from '../audience-access.js'
import type { Database } from '../db/index.js'
import { TimeCidKeyset } from '../db/pagination.js'

const POST = app.bsky.feed.post.$type
const MAX_THREAD_DESCENDANTS = 200

// A space its owner replaced stays open to the moderation service.
const currentSpace = (moderator: boolean) =>
  moderator ? sql`true` : sql`s.active`

type RecordRow = {
  uri: string
  cid: string
  json: string
  indexedAt: string
  replyParent: string | null
  violatesThreadGate: boolean | null
  violatesEmbeddingRules: boolean | null
  detached: boolean
  limited: boolean
  likes: number
  reposts: number
  replies: number
  viewerLike: string | null
  viewerRepost: string | null
}

const bytes = (text: string) =>
  ui8.fromString(text, 'utf8') as Uint8Array<ArrayBuffer>

const missing = () =>
  new AudienceRecord({ record: new Record({ record: bytes('null') }) })

const timestamp = (value: unknown) => {
  const date = new Date(value as string)
  return isNaN(date.getTime()) ? undefined : Timestamp.fromDate(date)
}

const earlier = (a?: Timestamp, b?: Timestamp) =>
  a && b ? (a.toDate() < b.toDate() ? a : b) : (a ?? b)

const audienceRecord = (row: RecordRow) => {
  let createdAt: Timestamp | undefined
  let json = row.json
  try {
    const record = JSON.parse(row.json)
    createdAt = timestamp(record?.createdAt)
    // What it answers is not theirs to know of.
    if (row.limited && record?.reply) {
      delete record.reply
      json = JSON.stringify(record)
    }
  } catch {
    return missing()
  }
  const indexedAt = timestamp(row.indexedAt)
  return new AudienceRecord({
    record: new Record({
      record: bytes(json),
      cid: row.cid,
      createdAt,
      indexedAt,
      sortedAt: earlier(createdAt, indexedAt),
    }),
    meta: new PostRecordMeta({
      isReply: !row.limited && !!row.replyParent,
      violatesThreadGate: !!row.violatesThreadGate,
      violatesEmbeddingRules: !!row.violatesEmbeddingRules || row.detached,
    }),
    likes: row.limited ? 0 : row.likes,
    reposts: row.limited ? 0 : row.reposts,
    replies: row.limited ? 0 : row.replies,
    limited: row.limited,
    viewerLike: (!row.limited && row.viewerLike) || undefined,
    viewerRepost: (!row.limited && row.viewerRepost) || undefined,
  })
}

// Two people can write the same like, so its cid does not tell them apart.
class SortAtUriKeyset extends TimeCidKeyset<{ sortAt: string; uri: string }> {
  labelResult(row: { sortAt: string; uri: string }) {
    return { primary: row.sortAt, secondary: row.uri }
  }
  labeledResultToCursor(labeled: { primary: string; secondary: string }) {
    const { primary, secondary } = super.labeledResultToCursor(labeled)
    return { primary, secondary: Buffer.from(secondary).toString('hex') }
  }
  cursorToLabeledResult(cursor: { primary: string; secondary: string }) {
    const secondary = Buffer.from(cursor.secondary, 'hex').toString()
    return super.cursorToLabeledResult({ ...cursor, secondary })
  }
}

export default (db: Database): Partial<ServiceImpl<typeof Service>> => ({
  async getAudienceRecords(req) {
    const { uris, viewerDid, includeQuoting, moderator } = req
    if (!viewerDid || !uris.length) return { records: uris.map(missing) }
    const viewer = boundDid(viewerDid)
    const owner = sql`s.did`
    const asMutual = maySee(owner, sql`r.did`, viewer)
    const asQuoted = mayOpenAsQuoted(
      owner,
      sql`r.did`,
      viewer,
      sql`p."quoteUri"`,
    )
    const counted = (row: string) =>
      sql`${sql.ref(`${row}.spaceUri`)} = r."spaceUri"
        and ${mayAccess(owner, sql.ref(`${row}.creator`))}
        and not ${takenDown(sql.ref(`${row}.uri`))}`
    const mine = (row: string) =>
      sql`${sql.ref(`${row}.spaceUri`)} = r."spaceUri"
        and not ${takenDown(sql.ref(`${row}.uri`))}`
    const open = sql`not ${takenDown(sql`r.uri`, sql`s.uri`)}
      and ${includeQuoting ? sql`(${asMutual} or ${asQuoted})` : asMutual}`
    const res = await sql<RecordRow>`
      select r.uri, r.cid, r.json, r."indexedAt", p."replyParent",
        p."violatesThreadGate", p."violatesEmbeddingRules",
        exists (
          select 1 from detached_quote dq where dq."postUri" = r.uri
        ) as detached,
        ${moderator ? sql`false` : sql`not ${asMutual}`} as limited,
        (select count(*) from space_like cl
          where cl.subject = r.uri and ${counted('cl')})::int as likes,
        (select count(*) from space_repost cr
          where cr.subject = r.uri and ${counted('cr')})::int as reposts,
        (select count(*) from space_post cp
          where cp."replyParent" = r.uri and ${counted('cp')})::int as replies,
        (select min(vl.uri) from space_like vl
          where vl.subject = r.uri and vl.creator = ${viewer}
            and ${mine('vl')}) as "viewerLike",
        (select min(vr.uri) from space_repost vr
          where vr.subject = r.uri and vr.creator = ${viewer}
            and ${mine('vr')}) as "viewerRepost"
      from space_record r
      join audience_space s on s.uri = r."spaceUri" and ${currentSpace(moderator)}
      left join space_post p on p.uri = r.uri
      where r.uri in (${sql.join(uris)})
        and r.collection in (${sql.join(READABLE)})
        and (r.collection <> ${POST} or p.uri is not null)
        and ${moderator ? sql`true` : open}
    `.execute(db.db)
    const byUri = keyBy(res.rows, 'uri')
    return {
      records: uris.map((uri) => {
        const row = byUri.get(uri)
        return row ? audienceRecord(row) : missing()
      }),
    }
  },

  async getAudienceEngagement(req) {
    const { subjectUri, viewerDid, limit, cursor } = req
    if (!viewerDid) return { uris: [] }
    const viewer = boundDid(viewerDid)
    const owner = sql`s.did`
    const { ref } = db.db.dynamic
    const keyset = new SortAtUriKeyset(ref('sortAt'), ref('uri'))
    const before = keyset.unpack(cursor)
    const res = await sql<{ uri: string; sortAt: string }>`
      select e.uri, e."sortAt"
      from ${sql.table(req.reposts ? 'space_repost' : 'space_like')} e
      join audience_space s on s.uri = e."spaceUri" and s.active
      join space_post p on p.uri = e.subject and p."spaceUri" = e."spaceUri"
      where e.subject = ${subjectUri}
        ${before ? sql`and (e."sortAt", e.uri) < (${before.primary}, ${before.secondary})` : sql``}
        and not ${takenDown(sql`p.uri`, sql`s.uri`, sql`e.uri`)}
        and ${maySee(owner, sql`p.creator`, viewer)}
        and ${maySee(owner, sql`e.creator`, viewer)}
      order by e."sortAt" desc, e.uri desc limit ${limit + 1}
    `.execute(db.db)
    const page = keyset.page(res.rows, limit)
    return { uris: page.items.map((row) => row.uri), cursor: page.cursor }
  },

  async getAudienceBlob(req) {
    const { recordUri, cid, moderator } = req
    if (!recordUri || !cid) return { servable: false }
    const servable = sql`not ${takenDown(sql`r.uri`, sql`s.uri`)}
      and ${mayAccess(sql`s.did`, sql`r.did`)}
      and not exists (
        select 1 from blob_takedown bt where bt.did = r.did and bt.cid = ${cid})`
    const res = await sql<{ spaceUri: string; did: string }>`
      select r."spaceUri", r.did from space_record r
      join audience_space s on s.uri = r."spaceUri" and ${currentSpace(moderator)}
      join space_post bp on bp.uri = r.uri
      where r.uri = ${recordUri}
        and jsonb_path_exists(
          r.json::jsonb,
          '$.** ? (@."$link" == $cid)',
          jsonb_build_object('cid', ${cid}::text))
        and ${moderator ? sql`true` : servable}
    `.execute(db.db)
    const found = res.rows.at(0)
    return { servable: !!found, spaceUri: found?.spaceUri, did: found?.did }
  },

  async getAudienceThread(req) {
    const { postUri, viewerDid, above, below, moderator } = req
    if (!viewerDid) return { uris: [] }
    const viewer = boundDid(viewerDid)
    const asMutual = maySee(sql`s.did`, sql`p.creator`, viewer)
    const asQuoted = mayOpenAsQuoted(
      sql`s.did`,
      sql`p.creator`,
      viewer,
      sql`p."quoteUri"`,
    )
    const opened = sql`not ${takenDown(sql`p.uri`, sql`s.uri`)}
      and (${asMutual} or ${asQuoted})`
    const anchor = await sql<{
      spaceUri: string
      owner: string
      limited: boolean
    }>`
      select p."spaceUri", s.did as owner, not ${asMutual} as limited
      from space_post p
      join audience_space s on s.uri = p."spaceUri" and ${currentSpace(moderator)}
      where p.uri = ${postUri}
        and ${moderator ? sql`true` : opened}
    `.execute(db.db)
    const found = anchor.rows.at(0)
    if (!found) return { uris: [] }
    // Not even what they once wrote there themselves comes with it.
    if (found.limited && !moderator) return { uris: [postUri] }
    const owner = boundDid(found.owner)
    const shown = moderator
      ? sql`p."spaceUri" = ${found.spaceUri}`
      : sql`p."spaceUri" = ${found.spaceUri}
      and not ${takenDown(sql`p.uri`)}
      and ${maySee(owner, sql`p.creator`, viewer)}`
    const [ancestors, descendants] = await Promise.all([
      sql<{ uri: string }>`
        with recursive ancestor(uri, parent, height) as (
          select p.uri, p."replyParent", 0 from space_post p
          where p.uri = ${postUri}
          union all
          select p.uri, p."replyParent", a.height + 1 from space_post p
          join ancestor a on p.uri = a.parent
          where a.height < ${above} and ${shown}
        )
        select uri from ancestor order by height
      `.execute(db.db),
      sql<{ uri: string }>`
        with recursive descendant(uri, "sortAt", depth) as (
          select p.uri, p."sortAt", 1 from space_post p
          where p."replyParent" = ${postUri} and 1 <= ${below} and ${shown}
          union all
          select p.uri, p."sortAt", d.depth + 1 from space_post p
          join descendant d on p."replyParent" = d.uri
          where d.depth < ${below} and ${shown}
        )
        select uri from descendant
        order by depth, "sortAt" desc, uri desc limit ${MAX_THREAD_DESCENDANTS}
      `.execute(db.db),
    ])
    return {
      uris: [...ancestors.rows, ...descendants.rows].map((row) => row.uri),
    }
  },
})
