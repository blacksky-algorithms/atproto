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
  isActive,
  labelledDown,
  mayAccess,
  mayOpenAsQuoted,
  maySee,
  showsReposts,
  spaceOf,
  stands,
  takenDown,
  wholeTime,
} from '../audience-access.js'
import type { Database } from '../db/index.js'
import { TimeCidKeyset } from '../db/pagination.js'

const POST = app.bsky.feed.post.$type
const REPOST = app.bsky.feed.repost.$type
const MAX_THREAD_DESCENDANTS = 200
// For each source, so that one cannot write another's labels out of the list.
const LABELS_SHOWN = 20
const MAX_LABEL_VALUE = 128

type LabelRow = {
  src: string
  val: string
  cts: string
  exp: string | null
  cid: string | null
}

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
  labels: LabelRow[]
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
    labels: row.labels.map((label) =>
      bytes(
        JSON.stringify({
          src: label.src,
          uri: row.uri,
          cid: label.cid ?? undefined,
          val: label.val,
          cts: label.cts,
          exp: label.exp ?? undefined,
        }),
      ),
    ),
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
    const { uris, viewerDid, includeQuoting, moderator, labelers } = req
    if (!viewerDid || !uris.length) return { records: uris.map(missing) }
    const viewer = boundDid(viewerDid)
    const owner = sql`s.did`
    const space = spaceOf('s')
    const asMutual = maySee(space, sql`r.did`, viewer)
    const asQuoted = mayOpenAsQuoted(
      space,
      sql`r.did`,
      viewer,
      sql`p."quoteUri"`,
    )
    const kept = (row: string) =>
      sql`not ${takenDown(sql.ref(`${row}.uri`))}
        and not ${labelledDown(sql.ref(`${row}.uri`), owner, sql.ref(`${row}.creator`), viewer)}`
    const counted = (row: string) =>
      sql`${sql.ref(`${row}.spaceUri`)} = r."spaceUri"
        and ${mayAccess(space, sql.ref(`${row}.creator`))}
        and ${kept(row)}`
    const mine = (row: string) =>
      sql`${sql.ref(`${row}.spaceUri`)} = r."spaceUri" and ${kept(row)}`
    const chosen = labelers.length
      ? sql`or sl.src in (${sql.join(labelers)})`
      : sql``
    const open = sql`not ${takenDown(sql`r.uri`, sql`s.uri`)}
      and not ${labelledDown(sql`r.uri`, owner, sql`r.did`, viewer)}
      and (r.collection <> ${REPOST} or ${showsReposts(space)})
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
          where cr.subject = r.uri and ${showsReposts(space)}
            and ${counted('cr')})::int as reposts,
        (select count(*) from space_post cp
          where cp."replyParent" = r.uri and ${counted('cp')})::int as replies,
        (select min(vl.uri) from space_like vl
          where vl.subject = r.uri and vl.creator = ${viewer}
            and ${mine('vl')}) as "viewerLike",
        (select min(vr.uri) from space_repost vr
          where vr.subject = r.uri and vr.creator = ${viewer}
            and ${showsReposts(space)} and ${mine('vr')}) as "viewerRepost",
        (select coalesce(json_agg(l), '[]'::json) from (
          select ln.src, ln.val, ln.cts, ln.exp, ln.cid from (
            select ld.*,
              row_number() over (partition by ld.src order by ld.val) as nth
            from (
              select distinct on (sl.src, sl.val)
                sl.src, sl.val, sl.cts, sl.exp, sl."subjectCid" as cid
              from space_label sl
              where sl.subject = r.uri and sl."spaceUri" = r."spaceUri"
                and ${stands('sl', sql`r.cid`)}
                and ${wholeTime(sql`sl.cts`)}
                and (sl.exp is null or ${wholeTime(sql`sl.exp`)})
                and length(sl.val) <= ${MAX_LABEL_VALUE}
                and (sl.src = s.did ${chosen})
              order by sl.src, sl.val, sl.cts desc, sl.uri desc) ld) ln
          where ln.nth <= ${LABELS_SHOWN}
          order by ln.src, ln.val) l) as labels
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
    const space = spaceOf('s')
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
        and not ${labelledDown(sql`p.uri`, owner, sql`p.creator`, viewer)}
        and not ${labelledDown(sql`e.uri`, owner, sql`e.creator`, viewer)}
        and ${req.reposts ? showsReposts(space) : sql`true`}
        and ${maySee(space, sql`p.creator`, viewer)}
        and ${maySee(space, sql`e.creator`, viewer)}
      order by e."sortAt" desc, e.uri desc limit ${limit + 1}
    `.execute(db.db)
    const page = keyset.page(res.rows, limit)
    return { uris: page.items.map((row) => row.uri), cursor: page.cursor }
  },

  async getAudienceBlob(req) {
    const { recordUri, cid, moderator, writer } = req
    if (!recordUri || !cid) return { servable: false }
    const holder = writer ? sql`r.did` : sql`null`
    const servable = sql`not ${takenDown(sql`r.uri`, sql`s.uri`)}
      and not ${labelledDown(sql`r.uri`, sql`s.did`, sql`r.did`, holder)}
      and ${writer ? isActive(sql`r.did`) : mayAccess(spaceOf('s'), sql`r.did`)}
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
    const asMutual = maySee(spaceOf('s'), sql`p.creator`, viewer)
    const asQuoted = mayOpenAsQuoted(
      spaceOf('s'),
      sql`p.creator`,
      viewer,
      sql`p."quoteUri"`,
    )
    const opened = sql`not ${takenDown(sql`p.uri`, sql`s.uri`)}
      and not ${labelledDown(sql`p.uri`, sql`s.did`, sql`p.creator`, viewer)}
      and (${asMutual} or ${asQuoted})`
    const anchor = await sql<{
      spaceUri: string
      owner: string
      audience: string
      limited: boolean
    }>`
      select p."spaceUri", s.did as owner, s.audience,
        not ${asMutual} as limited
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
    const space = { owner, audience: sql`${found.audience}::varchar` }
    const shown = moderator
      ? sql`p."spaceUri" = ${found.spaceUri}`
      : sql`p."spaceUri" = ${found.spaceUri}
      and not ${takenDown(sql`p.uri`)}
      and not ${labelledDown(sql`p.uri`, owner, sql`p.creator`, viewer)}
      and ${maySee(space, sql`p.creator`, viewer)}`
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
