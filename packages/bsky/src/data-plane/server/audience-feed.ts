import { type RawBuilder, sql } from 'kysely'
import { FeedType } from '../../proto/bsky_pb.js'
import {
  boundDid,
  follows,
  labelledDown,
  mayAccess,
  maySee,
  showsReposts,
  spaceOf,
  takenDown,
} from './audience-access.js'
import type { Database } from './db/index.js'

/** Shaped as a `feed_item` row, so a feed can sort the two together. */
export type AudienceFeedRow = {
  uri: string
  cid: string
  type: 'post' | 'repost'
  postUri: string
  originatorDid: string
  sortAt: string
}

const MEDIA_EMBEDS = ['app.bsky.embed.images', 'app.bsky.embed.gallery']
const VIDEO_EMBEDS = ['app.bsky.embed.video', 'community.blacksky.embed.video']

const postColumns = sql`p.uri, p.cid, 'post' as type, p.uri as "postUri",
  p.creator as "originatorDid", p."sortAt"`
const repostColumns = sql`x.uri, x.cid, 'repost' as type, x.subject as "postUri",
  x.creator as "originatorDid", x."sortAt"`
const newestFirst = (row: RawBuilder<unknown>) =>
  sql`order by ${row}."sortAt" desc, ${row}.cid desc`

/**
 * Posts and reposts in the spaces `viewerDid` may read, by the accounts they
 * follow and by themselves. `bounds` is a run of `AND` conditions on the
 * unqualified `"sortAt"` and `"cid"` of each row.
 */
export const getAudienceTimelineRows = async (
  db: Database,
  opts: { viewerDid: string; limit: number; bounds: RawBuilder<unknown> },
): Promise<AudienceFeedRow[]> => {
  const { limit, bounds } = opts
  const viewer = boundDid(opts.viewerDid)
  const owner = sql`sp.did`
  const space = spaceOf('sp')
  const followed = (creator: RawBuilder<unknown>) =>
    sql`(${creator} = ${viewer} or ${follows(viewer, creator)})`
  const res = await sql<AudienceFeedRow>`
    with readable as (
      select s.uri, s.did, s.audience from audience_space s
      where s.active is true and s.did = ${viewer}
      union all
      select s.uri, s.did, s.audience from follow rf
      join audience_space s on s.did = rf."subjectDid" and s.active is true
      where rf.creator = ${viewer} and ${mayAccess(spaceOf('s'), viewer)}
    )
    select i.* from readable sp cross join lateral (
      (select ${postColumns} from space_post p
        where p."spaceUri" = sp.uri ${bounds}
          and ${followed(sql`p.creator`)}
          and ${mayAccess(space, sql`p.creator`)}
          and not ${takenDown(sql`p.uri`, sql`sp.uri`)}
          and not ${labelledDown(sql`p.uri`, owner, sql`p.creator`, viewer)}
        ${newestFirst(sql`p`)} limit ${limit})
      union all
      (select ${repostColumns} from space_repost x
        where x."spaceUri" = sp.uri ${bounds}
          and ${showsReposts(space)}
          and ${followed(sql`x.creator`)}
          and ${mayAccess(space, sql`x.creator`)}
          and not ${takenDown(sql`x.uri`)}
          and not ${labelledDown(sql`x.uri`, owner, sql`x.creator`, viewer)}
          and exists (
            select 1 from space_post xp
            where xp.uri = x.subject and xp."spaceUri" = sp.uri
              and ${mayAccess(space, sql`xp.creator`)}
              and not ${takenDown(sql`xp.uri`, sql`sp.uri`)}
              and not ${labelledDown(sql`xp.uri`, owner, sql`xp.creator`, viewer)})
        ${newestFirst(sql`x`)} limit ${limit})
    ) i
    ${newestFirst(sql`i`)} limit ${limit}
  `.execute(db.db)
  return res.rows
}

const embedIs = (types: string[]) => sql`exists (
  select 1 from space_record er
  where er.uri = p.uri
    and coalesce(er.json::jsonb #>> '{embed,media,$type}',
      er.json::jsonb #>> '{embed,$type}') = any(${sql.val(types)}::text[]))`

/**
 * Posts and reposts `actorDid` made in audience spaces, as far as `viewerDid`
 * may see them.
 */
export const getAudienceAuthorRows = async (
  db: Database,
  opts: {
    actorDid: string
    viewerDid: string
    limit: number
    bounds: RawBuilder<unknown>
    feedType: FeedType
  },
): Promise<AudienceFeedRow[]> => {
  const { limit, bounds, feedType } = opts
  const actor = boundDid(opts.actorDid)
  const viewer = boundDid(opts.viewerDid)
  const owner = sql`s.did`
  const space = spaceOf('s')
  const postsOnly =
    feedType === FeedType.POSTS_WITH_MEDIA ||
    feedType === FeedType.POSTS_WITH_VIDEO
  const which =
    feedType === FeedType.POSTS_WITH_MEDIA
      ? sql`and ${embedIs(MEDIA_EMBEDS)}`
      : feedType === FeedType.POSTS_WITH_VIDEO
        ? sql`and ${embedIs(VIDEO_EMBEDS)}`
        : feedType === FeedType.POSTS_NO_REPLIES
          ? sql`and p."replyParent" is null`
          : feedType === FeedType.POSTS_AND_AUTHOR_THREADS
            ? sql`and (p."replyParent" is null or starts_with(p."replyRoot",
                p."spaceUri" || '/' || ${actor} || '/'))`
            : sql``
  const reposts = postsOnly
    ? sql``
    : sql`union all
      (select ${repostColumns} from space_repost x
        join audience_space s on s.uri = x."spaceUri" and s.active
        where x.creator = ${actor} ${bounds}
          and ${showsReposts(space)}
          and ${maySee(space, sql`x.creator`, viewer)}
          and not ${takenDown(sql`x.uri`)}
          and not ${labelledDown(sql`x.uri`, owner, sql`x.creator`, viewer)}
          and exists (
            select 1 from space_post xp
            where xp.uri = x.subject and xp."spaceUri" = x."spaceUri"
              and ${maySee(space, sql`xp.creator`, viewer)}
              and not ${takenDown(sql`xp.uri`, sql`s.uri`)}
              and not ${labelledDown(sql`xp.uri`, owner, sql`xp.creator`, viewer)})
        ${newestFirst(sql`x`)} limit ${limit})`
  const res = await sql<AudienceFeedRow>`
    select i.* from (
      (select ${postColumns} from space_post p
        join audience_space s on s.uri = p."spaceUri" and s.active
        where p.creator = ${actor} ${bounds} ${which}
          and ${maySee(space, sql`p.creator`, viewer)}
          and not ${takenDown(sql`p.uri`, sql`s.uri`)}
          and not ${labelledDown(sql`p.uri`, owner, sql`p.creator`, viewer)}
        ${newestFirst(sql`p`)} limit ${limit})
      ${reposts}
    ) i
    ${newestFirst(sql`i`)} limit ${limit}
  `.execute(db.db)
  return res.rows
}
