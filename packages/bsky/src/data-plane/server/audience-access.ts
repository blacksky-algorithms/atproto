import { type RawBuilder, type SqlBool, sql } from 'kysely'
import { isValidDid } from '@atproto/syntax'
import { NOTIFICATION_REASON } from '../../api/app/bsky/notification/constants.js'
import {
  CLOSE_FRIENDS,
  LISTS,
  MUTUALS,
} from '../../api/community/blacksky/audience/space.js'
import { app } from '../../lexicons/index.js'

const POST = app.bsky.feed.post.$type
const REPOST = app.bsky.feed.repost.$type

/** The kinds of record a space is read for. */
export const READABLE = [POST, app.bsky.feed.like.$type, REPOST]

/**
 * A DID as SQL: a column of the enclosing query or a bound value. The table
 * aliases used below (af, ab, alb, al, ali, aa, atd, ar, asp, apo, avr, asl,
 * alr, acf, als, aff, afb, alf, atf) must not be used by a caller.
 */
export type DidSql = RawBuilder<unknown>
export type UriSql = RawBuilder<unknown>

/** A space as SQL: its owner and which audience of theirs it is for. */
export type SpaceSql = { owner: DidSql; audience: RawBuilder<unknown> }

/** The space in the `audience_space` row that `alias` names. */
export const spaceOf = (alias: string): SpaceSql => ({
  owner: sql.ref(`${alias}.did`),
  audience: sql.ref(`${alias}.audience`),
})

/** What `owner` shares with an audience, whether or not a space holds it. */
export const sharedWith = (audience: string, owner: DidSql): SpaceSql => ({
  owner,
  audience: sql.lit(audience),
})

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

/** The choices of close friends in the lists `owner` keeps now, as `acf`. */
export const choicesOf = (owner: DidSql) => sql`space_close_friend acf
  join audience_space als on als.uri = acf."spaceUri"
    and als.active and als.audience = ${sql.lit(LISTS)}
    and als.did = acf.creator
  where acf.creator = ${owner}`

/**
 * Whether `owner` chose `viewer` as a close friend and `viewer` has not left.
 * A choice stands only by the two follows it names, so following again after
 * an unfollow does not bring it back.
 */
export const isCloseFriend = (owner: DidSql, viewer: DidSql) => sql<SqlBool>`(
  exists (
    select 1 from ${choicesOf(owner)} and acf."subjectDid" = ${viewer}
      and exists (
        select 1 from follow aff
        where aff.uri = acf."followUri" and aff.creator = acf.creator
          and aff."subjectDid" = acf."subjectDid")
      and exists (
        select 1 from follow afb
        where afb.uri = acf."followedByUri"
          and afb.creator = acf."subjectDid"
          and afb."subjectDid" = acf.creator))
  and not exists (
    select 1 from audience_left alf
    where alf."ownerDid" = ${owner} and alf.did = ${viewer}))`

/**
 * The one rule for who may see what an account shares in a space: its mutuals,
 * or those of them it chose as close friends. A space for no audience known
 * here is its owner's alone.
 */
export const mayAccess = (space: SpaceSql, viewer: DidSql) => sql<SqlBool>`(
  ${isActive(space.owner)} and ${isActive(viewer)}
  and (${space.owner} = ${viewer} or (
    ${isMutual(space.owner, viewer)}
    and (${space.audience} = ${sql.lit(MUTUALS)}
      or (${space.audience} = ${sql.lit(CLOSE_FRIENDS)}
        and ${isCloseFriend(space.owner, viewer)})))))`

/** Whether `viewer` may see what `writer` wrote in `space`. */
export const maySee = (space: SpaceSql, writer: DidSql, viewer: DidSql) =>
  sql<SqlBool>`(${writer} = ${viewer}
    or (${mayAccess(space, viewer)} and ${mayAccess(space, writer)}))`

/**
 * Whether `viewer` wrote the public post at `quoteUri`, which `writer` quotes.
 * Only in a space shared with mutuals: elsewhere it would tell them who is in it.
 */
export const mayOpenAsQuoted = (
  space: SpaceSql,
  writer: DidSql,
  viewer: DidSql,
  quoteUri: UriSql,
) => sql<SqlBool>`(
  ${space.audience} = ${sql.lit(MUTUALS)}
  and starts_with(${quoteUri}, 'at://' || ${viewer} || '/app.bsky.feed.post/')
  and ${mayAccess(space, writer)} and ${isActive(viewer)}
  and not ${blocks(writer, viewer)} and not ${blocks(viewer, writer)}
  and not ${blocks(space.owner, viewer)} and not ${blocks(viewer, space.owner)})`

/** Whether reposts are shown in a space: only in one shared with mutuals. */
export const showsReposts = (space: SpaceSql) =>
  sql<SqlBool>`${space.audience} = ${sql.lit(MUTUALS)}`

export const takenDown = (...uris: UriSql[]) => sql<SqlBool>`exists (
  select 1 from space_takedown atd where atd.uri in (${sql.join(uris)}))`

const TAKEDOWN = '!takedown'

const WHOLE_TIME = '^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3}Z$'

/** The moderation account, when one is named. */
export const moderationNamed = (): string | undefined => {
  const did = (process.env.MOD_SERVICE_DID ?? '').split('#')[0]
  return isValidDid(did) ? did : undefined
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
 * does not keep a record from the one who wrote it. While no moderation
 * account is named, every record is kept from everyone.
 */
export const labelledDown = (
  uri: UriSql,
  owner: DidSql,
  writer: DidSql,
  viewer: DidSql,
) => {
  const moderation = moderationNamed()
  if (!moderation) return sql<SqlBool>`true`
  return sql<SqlBool>`exists (
    select 1 from space_label asl
    join space_record alr
      on alr.uri = asl.subject and alr."spaceUri" = asl."spaceUri"
    where asl.subject = ${uri} and asl.val = ${TAKEDOWN}
      and ${stands('asl', sql`alr.cid`)}
      and (asl.src = ${moderation}
        or (asl.src = ${owner} and ${writer} is distinct from ${viewer})))`
}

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
    and (ar.collection <> ${REPOST} or ${showsReposts(spaceOf('asp'))})
    and (${maySee(spaceOf('asp'), sql`ar.did`, viewer)}
      or (${asQuoted}
        and ${mayOpenAsQuoted(spaceOf('asp'), sql`ar.did`, viewer, sql`apo."quoteUri"`)})))`

const inSpace = (uri: UriSql) => sql<SqlBool>`starts_with(${uri}, 'at:space/')`

// The older address of a post kept for a community, which is not public.
const inCommunity = (uri: UriSql) =>
  sql<SqlBool>`split_part(${uri}, '/', 4) = 'space'`

/** Whether neither a record nor what it is about is in a space. */
export const outsideSpaces = (record: UriSql, subject: UriSql) =>
  sql<SqlBool>`(not ${inSpace(record)}
    and (${subject} is null or not ${inSpace(subject)}))`

// The record that chose them is not theirs to open, so being told of it rests
// on being that close friend still.
const toldOfBeingChosen = (record: UriSql, viewer: DidSql) =>
  sql<SqlBool>`exists (
    select 1 from space_close_friend atf
    where atf.uri = ${record} and atf."subjectDid" = ${viewer}
      and ${mayAccess(sharedWith(CLOSE_FRIENDS, sql`atf.creator`), viewer)})`

/**
 * Whether `viewer` may be told of a record in a space: they may open it, and
 * what it is about, and what a repost it came by passes on. What it is about
 * is otherwise public. A record outside every space is never told of as being
 * about one inside. The author of a quoted post is told of the quote alone,
 * and a close friend of having been chosen.
 */
export const mayBeTold = (
  record: UriSql,
  subject: UriSql,
  viewer: DidSql,
  reason: RawBuilder<unknown>,
) =>
  sql<SqlBool>`(${inSpace(record)}
    and case when ${reason} = ${sql.lit(NOTIFICATION_REASON.CLOSE_FRIEND_ADDED)}
      then ${subject} is null and ${toldOfBeingChosen(record, viewer)}
      else ${mayOpen(record, viewer, sql`${reason} = 'quote'`)}
        and (${subject} is null
          or (not ${inSpace(subject)} and not ${inCommunity(subject)})
          or (${mayOpen(subject, viewer)} and not exists (
            select 1 from space_repost avr
            where avr.uri = ${subject}
              and not ${mayOpen(sql`avr.subject`, viewer)})))
      end)`
