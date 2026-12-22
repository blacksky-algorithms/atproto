import { type RawBuilder, type SqlBool, sql } from 'kysely'
import { isValidDid } from '@atproto/syntax'
import { app } from '../../lexicons/index.js'

const POST = app.bsky.feed.post.$type

/** The kinds of record a space is read for. */
export const READABLE = [
  POST,
  app.bsky.feed.like.$type,
  app.bsky.feed.repost.$type,
]

/**
 * A DID as SQL: a column of the enclosing query or a bound value. The table
 * aliases used below (af, ab, alb, al, ali, aa, atd, ar, asp, apo, avr, asl,
 * alr) must not be used by a caller.
 */
export type DidSql = RawBuilder<unknown>
export type UriSql = RawBuilder<unknown>

export const boundDid = (did: string): DidSql => sql`${did}::varchar`

export const follows = (from: DidSql, to: DidSql) => sql<SqlBool>`exists (
  select 1 from follow af
  where af.creator = ${from} and af."subjectDid" = ${to})`

// An entry counts only when the list's owner wrote it.
export const blocks = (from: DidSql, to: DidSql) => sql<SqlBool>`(exists (
    select 1 from actor_block ab
    where ab.creator = ${from} and ab."subjectDid" = ${to})
  or exists (
    select 1 from list_block alb
    join list al on al.uri = alb."subjectUri"
    join list_item ali on ali."listUri" = al.uri and ali.creator = al.creator
    where alb.creator = ${from} and ali."subjectDid" = ${to}))`

export const isActive = (did: DidSql) => sql<SqlBool>`exists (
  select 1 from actor aa
  where aa.did = ${did}
    and aa."takedownRef" is null
    and coalesce(aa."upstreamStatus", '') in ('', 'active'))`

export const isMutual = (a: DidSql, b: DidSql) => sql<SqlBool>`(
  ${follows(a, b)} and ${follows(b, a)}
  and not ${blocks(a, b)} and not ${blocks(b, a)})`

/** The one rule for who may see what an account shares with its mutuals. */
export const mayAccess = (owner: DidSql, viewer: DidSql) => sql<SqlBool>`(
  ${isActive(owner)} and ${isActive(viewer)}
  and (${owner} = ${viewer} or ${isMutual(owner, viewer)}))`

/** Whether `viewer` may see what `writer` wrote in the space of `owner`. */
export const maySee = (owner: DidSql, writer: DidSql, viewer: DidSql) =>
  sql<SqlBool>`(${writer} = ${viewer}
    or (${mayAccess(owner, viewer)} and ${mayAccess(owner, writer)}))`

/** Whether `viewer` wrote the public post at `quoteUri`, which `writer` quotes. */
export const mayOpenAsQuoted = (
  owner: DidSql,
  writer: DidSql,
  viewer: DidSql,
  quoteUri: UriSql,
) => sql<SqlBool>`(
  starts_with(${quoteUri}, 'at://' || ${viewer} || '/app.bsky.feed.post/')
  and ${mayAccess(owner, writer)} and ${isActive(viewer)}
  and not ${blocks(writer, viewer)} and not ${blocks(viewer, writer)}
  and not ${blocks(owner, viewer)} and not ${blocks(viewer, owner)})`

export const takenDown = (...uris: UriSql[]) => sql<SqlBool>`exists (
  select 1 from space_takedown atd where atd.uri in (${sql.join(uris)}))`

const TAKEDOWN = '!takedown'

const WHOLE_TIME = '^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3}Z$'

/** The moderation account, when one is named. */
export const moderationNamed = (): string | undefined => {
  const did = (process.env.MOD_SERVICE_DID ?? '').split('#')[0]
  return isValidDid(did) ? did : undefined
}

/** The moderation account. While none is named, nothing in a space is read. */
export const moderationDid = (): string => {
  const did = moderationNamed()
  if (!did) throw new Error('MOD_SERVICE_DID names no account')
  return did
}

/** Refuses to start reading spaces while no moderation account is named. */
export const assertModerationNamed = () => {
  if (process.env.BSKY_AUDIENCE_ENABLED === 'true' && !moderationNamed()) {
    throw new Error('BSKY_AUDIENCE_ENABLED needs MOD_SERVICE_DID to name it')
  }
}

/**
 * Whether `time` is in the one form the indexer stores a label's times in,
 * which sorts as text. A time in another form is not one it stored.
 */
export const wholeTime = (time: UriSql) => sql<SqlBool>`${time} ~ ${WHOLE_TIME}`

/**
 * Whether the label row `label` stands for the version `cid` of a record. An
 * end that is not a whole time is not taken to have come.
 */
export const stands = (label: string, cid: UriSql) => {
  const version = sql.ref(`${label}.subjectCid`)
  const until = sql.ref(`${label}.exp`)
  return sql<SqlBool>`((${version} is null or ${version} = ${cid})
    and (${until} is null or not ${wholeTime(until)}
      or ${until} > ${new Date().toISOString()}))`
}

/**
 * Whether a `!takedown` label keeps the record at `uri` from `viewer`. One
 * counts from the moderation account, and from the space's owner, whose own
 * does not keep a record from the one who wrote it.
 */
export const labelledDown = (
  uri: UriSql,
  owner: DidSql,
  writer: DidSql,
  viewer: DidSql,
) => sql<SqlBool>`exists (
  select 1 from space_label asl
  join space_record alr
    on alr.uri = asl.subject and alr."spaceUri" = asl."spaceUri"
  where asl.subject = ${uri} and asl.val = ${TAKEDOWN}
    and ${stands('asl', sql`alr.cid`)}
    and (asl.src = ${moderationDid()}
      or (asl.src = ${owner} and ${writer} is distinct from ${viewer})))`

/**
 * Whether `viewer` may open the record at `uri`: whole, or where `asQuoted`
 * holds, as the limited view kept for the author of a post it quotes.
 */
export const mayOpen = (
  uri: UriSql,
  viewer: DidSql,
  asQuoted: RawBuilder<unknown> = sql`true`,
) => sql<SqlBool>`exists (
  select 1 from space_record ar
  join audience_space asp on asp.uri = ar."spaceUri" and asp.active
  left join space_post apo on apo.uri = ar.uri
  where ar.uri = ${uri}
    and ar.collection in (${sql.join(READABLE)})
    and (ar.collection <> ${POST} or apo.uri is not null)
    and not ${takenDown(sql`ar.uri`, sql`asp.uri`)}
    and not ${labelledDown(sql`ar.uri`, sql`asp.did`, sql`ar.did`, viewer)}
    and (${maySee(sql`asp.did`, sql`ar.did`, viewer)}
      or (${asQuoted}
        and ${mayOpenAsQuoted(sql`asp.did`, sql`ar.did`, viewer, sql`apo."quoteUri"`)})))`

const inSpace = (uri: UriSql) => sql<SqlBool>`starts_with(${uri}, 'at:space/')`

// The older address of a post kept for a community, which is not public.
const inCommunity = (uri: UriSql) =>
  sql<SqlBool>`split_part(${uri}, '/', 4) = 'space'`

/** Whether neither a record nor what it is about is in a space. */
export const outsideSpaces = (record: UriSql, subject: UriSql) =>
  sql<SqlBool>`(not ${inSpace(record)}
    and (${subject} is null or not ${inSpace(subject)}))`

/**
 * Whether `viewer` may be told of a record in a space: they may open it, and
 * what it is about, and what a repost it came by passes on. What it is about
 * is otherwise public. A record outside every space is never told of as being
 * about one inside. The author of a quoted post is told of the quote alone.
 */
export const mayBeTold = (
  record: UriSql,
  subject: UriSql,
  viewer: DidSql,
  reason: RawBuilder<unknown>,
) =>
  sql<SqlBool>`(${inSpace(record)}
    and ${mayOpen(record, viewer, sql`${reason} = 'quote'`)}
    and (${subject} is null
      or (not ${inSpace(subject)} and not ${inCommunity(subject)})
      or (${mayOpen(subject, viewer)} and not exists (
        select 1 from space_repost avr
        where avr.uri = ${subject}
          and not ${mayOpen(sql`avr.subject`, viewer)}))))`
