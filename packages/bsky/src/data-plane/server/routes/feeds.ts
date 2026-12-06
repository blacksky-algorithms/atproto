import assert from 'node:assert'
import { Code, ConnectError, type ServiceImpl } from '@connectrpc/connect'
import { type SqlBool, sql } from 'kysely'
import { blackskySpaceUri } from '../../../api/community/blacksky/space-uri.js'
import { app } from '../../../lexicons/index.js'
import type { Service } from '../../../proto/bsky_connect.js'
import { FeedType } from '../../../proto/bsky_pb.js'
import type { Database } from '../db/index.js'
import { TimeCidKeyset, paginate } from '../db/pagination.js'
import {
  type CommunityPostRow,
  communityPostFromRow,
} from './community-util.js'

type SortableRow = { sortAt: string; cid: string }

const bySortAtCidDesc = (a: SortableRow, b: SortableRow) => {
  if (a.sortAt > b.sortAt) return -1
  if (a.sortAt < b.sortAt) return 1
  return a.cid > b.cid ? -1 : 1
}

const STUB_POST_LIKE = '%/community.blacksky.feed.post/%'
const isStubPostUri = (uri: string) =>
  uri.includes('/community.blacksky.feed.post/')

const MEDIA_EMBED_TYPES = ['app.bsky.embed.images', 'app.bsky.embed.gallery']
const VIDEO_EMBED_TYPES = [
  'app.bsky.embed.video',
  'community.blacksky.embed.video',
]

// Legacy community posts and the Blacksky space's are one community on merged
// surfaces; every other space stays off them. Each space row is still gated
// per viewer when its view is built.
const blackskyTier = (column: string) => {
  const space = blackskySpaceUri()
  return space
    ? sql<SqlBool>`(${sql.ref(column)} IS NULL OR ${sql.ref(column)} = ${space})`
    : sql<SqlBool>`${sql.ref(column)} IS NULL`
}

const embedTypeFilter = (types: string[]) =>
  sql<SqlBool>`("embed"->>'$type' = any(${sql.val(types)}::text[]) OR "embed"->'media'->>'$type' = any(${sql.val(types)}::text[]))`

export default (db: Database): Partial<ServiceImpl<typeof Service>> => ({
  async getAuthorFeed(req) {
    const { actorDid, limit, cursor, feedType } = req
    const { ref } = db.db.dynamic

    // defaults to posts, reposts, and replies
    let builder = db.db
      .selectFrom('feed_item')
      .innerJoin('post', 'post.uri', 'feed_item.postUri')
      .selectAll('feed_item')
      .where('originatorDid', '=', actorDid)

    if (feedType === FeedType.POSTS_WITH_MEDIA) {
      builder = builder
        // only your own posts
        .where('type', '=', 'post')
        // only posts with media
        .where((eb) =>
          eb.or([
            eb.exists(
              eb
                .selectFrom('post_embed_image')
                .select('post_embed_image.postUri')
                .whereRef('post_embed_image.postUri', '=', 'feed_item.postUri'),
            ),
            eb.exists(
              eb
                .selectFrom('post_embed_gallery_image')
                .select('post_embed_gallery_image.postUri')
                .whereRef(
                  'post_embed_gallery_image.postUri',
                  '=',
                  'feed_item.postUri',
                ),
            ),
          ]),
        )
    } else if (feedType === FeedType.POSTS_WITH_VIDEO) {
      builder = builder
        // only your own posts
        .where('type', '=', 'post')
        // only posts with video
        .where(({ eb, exists }) =>
          exists(
            eb
              .selectFrom('post_embed_video')
              .select('post_embed_video.postUri')
              .whereRef('post_embed_video.postUri', '=', 'feed_item.postUri'),
          ),
        )
    } else if (feedType === FeedType.POSTS_NO_REPLIES) {
      builder = builder.where((eb) =>
        eb.or([eb('post.replyParent', 'is', null), eb('type', '=', 'repost')]),
      )
    } else if (feedType === FeedType.POSTS_AND_AUTHOR_THREADS) {
      builder = builder.where((eb) =>
        eb.or([
          eb('type', '=', 'repost'),
          eb('post.replyParent', 'is', null),
          eb('post.replyRoot', 'like', `at://${actorDid}/%`),
        ]),
      )
    }

    const keyset = new TimeCidKeyset(
      ref('feed_item.sortAt'),
      ref('feed_item.cid'),
    )

    builder = paginate(builder, {
      limit,
      cursor,
      keyset,
    })

    const feedItems = await builder.execute()

    if (!req.includeCommunityPosts) {
      const page = keyset.page(feedItems, limit)
      return {
        items: page.items.map(feedItemFromRow),
        cursor: page.cursor,
      }
    }

    // Every source fetches one row past the limit; the merge keeps that extra
    // row so the page can tell whether more exist.
    const [communityRows, communityReposts] = await Promise.all([
      getCommunityAuthorRows(db, { actorDid, limit, cursor, feedType }),
      getCommunityRepostEntries(db, {
        actorDid,
        limit: limit + 1,
        cursor,
        feedType,
      }),
    ])
    const merged = mergeWithCommunityRows(
      [
        ...feedItems.map((row) => ({
          sortAt: row.sortAt,
          cid: row.cid,
          item: feedItemFromRow(row),
        })),
        ...communityReposts.entries,
      ],
      communityRows,
      limit + 1,
      communityReposts.rows,
    )
    const page = keyset.page(merged.entries, limit)
    const pageUris = new Set(page.items.map((m) => m.item.uri))

    return {
      items: page.items.map((m) => m.item),
      cursor: page.cursor,
      communityPosts: merged.communityPosts.filter((post) =>
        pageUris.has(post.uri),
      ),
    }
  },

  async getTimeline(req) {
    const { actorDid, limit, cursor, since } = req
    const { ref } = db.db.dynamic

    const keyset = new TimeCidKeyset(
      ref('feed_item.sortAt'),
      ref('feed_item.cid'),
    )
    assertValidSince(keyset, since)

    // Parse cursor for the LATERAL query
    const cursorValues = keyset.unpack(cursor)
    const sinceValues = keyset.unpack(since)

    // Use LATERAL JOIN to force PostgreSQL to use feed_item_originator_cursor_idx
    // per followed DID, instead of scanning the entire feed_item table backwards.
    // This is O(follows * limit) index lookups instead of O(feed_item rows).
    const cursorClause = sql`${
      cursorValues
        ? sql`AND ("sortAt", "cid") < (${cursorValues.primary}, ${cursorValues.secondary})`
        : sql``
    } ${
      sinceValues
        ? sql`AND ("sortAt", "cid") > (${sinceValues.primary}, ${sinceValues.secondary})`
        : sql``
    }`
    // A repost of a community post is a feed_item like any other; a
    // non-member's page must not carry it, or lose a slot to it.
    const stubClause = req.includeCommunityPosts
      ? sql``
      : sql`AND "feed_item"."postUri" NOT LIKE ${STUB_POST_LIKE}`
    // One extra row proves that another page exists.
    const fetchLimit = limit + 1

    const followRes = await sql<{
      uri: string
      cid: string
      type: string
      postUri: string
      originatorDid: string
      sortAt: string
    }>`
      SELECT fi.* FROM (
        SELECT "subjectDid" FROM "follow" WHERE "creator" = ${actorDid}
      ) AS followed
      CROSS JOIN LATERAL (
        SELECT * FROM "feed_item"
        WHERE "feed_item"."originatorDid" = followed."subjectDid"
          ${cursorClause}
          ${stubClause}
        ORDER BY "feed_item"."sortAt" DESC, "feed_item"."cid" DESC
        LIMIT ${fetchLimit}
      ) AS fi
      ORDER BY fi."sortAt" DESC, fi."cid" DESC
      LIMIT ${fetchLimit}
    `.execute(db.db)

    // Self-posts query uses the originator index directly
    let selfQb = db.db
      .selectFrom('feed_item')
      .where('feed_item.originatorDid', '=', actorDid)
      .$if(!req.includeCommunityPosts, (qb) =>
        qb.where('feed_item.postUri', 'not like', STUB_POST_LIKE),
      )
      .selectAll('feed_item')

    selfQb = paginate(selfQb, {
      limit,
      cursor,
      since,
      keyset,
      tryIndex: true,
    })

    const selfRes = await selfQb.execute()
    const followRows = followRes.rows

    // Use own posts to fill space left by followed-account posts. When followed-account
    // posts already fill the page, still allow up to 10 own posts into the merged results.
    const selfLimit = Math.max(
      // Allow up to 10 own posts even when followed-account posts can fill the page.
      Math.min(limit, 10),
      // Allow enough own posts to fill the slots not occupied by followed-account posts.
      limit - Math.min(followRows.length, limit),
    )

    // The extra own post proves that another page exists, but is not part of this page.
    const selfHasMore = selfRes.length > selfLimit

    const selfItems = selfRes.slice(0, selfLimit)
    const feedItems = [...followRows, ...selfItems].sort(bySortAtCidDesc)

    if (!req.includeCommunityPosts) {
      return finishTimelinePage(
        keyset,
        keyset.page(feedItems, limit),
        feedItemFromRow,
        since,
        selfHasMore,
      )
    }

    const [communityRows, subjectRows, spaceReposts] = await Promise.all([
      getCommunityTimelineRows(db, {
        actorDid,
        limit: fetchLimit,
        cursorClause,
      }),
      getCommunitySubjectRows(
        db,
        feedItems
          .filter((row) => row.type === 'repost' && isStubPostUri(row.postUri))
          .map((row) => row.postUri),
      ),
      getSpaceRepostTimelineEntries(db, {
        actorDid,
        limit: fetchLimit,
        cursorClause,
      }),
    ])
    const merged = mergeWithCommunityRows(
      [
        ...feedItems.map((row) => ({
          sortAt: row.sortAt,
          cid: row.cid,
          item: feedItemFromRow(row),
        })),
        ...spaceReposts.entries,
      ],
      communityRows,
      fetchLimit,
      [...subjectRows, ...spaceReposts.rows],
    )
    const page = keyset.page(merged.entries, limit)
    const pageUris = new Set(page.items.map((m) => m.item.uri))

    return {
      ...finishTimelinePage(
        keyset,
        page,
        (entry) => entry.item,
        since,
        selfHasMore,
      ),
      communityPosts: merged.communityPosts.filter((post) =>
        pageUris.has(post.uri),
      ),
    }
  },

  async getListFeed(req) {
    const { listUri, cursor, since, limit } = req
    const { ref } = db.db.dynamic
    const list = await db.db
      .selectFrom('list')
      .where('uri', '=', listUri)
      .select('purpose')
      .executeTakeFirst()

    const keyset = new TimeCidKeyset(ref('post.sortAt'), ref('post.cid'))
    assertValidSince(keyset, since)
    const cursorValues = keyset.unpack(cursor)
    const sinceValues = keyset.unpack(since)

    // Use LATERAL JOIN to force PostgreSQL to use post_creator_cursor_idx
    // per list member, instead of scanning the entire post table backwards.
    const cursorClause = cursorValues
      ? sql`AND ("sortAt", "cid") < (${cursorValues.primary}, ${cursorValues.secondary})`
      : sql``
    const sinceClause = sinceValues
      ? sql`AND ("sortAt", "cid") > (${sinceValues.primary}, ${sinceValues.secondary})`
      : sql``
    const optOutClause =
      list?.purpose === app.bsky.graph.defs.Referencelist
        ? sql`AND NOT EXISTS (
            SELECT 1 FROM "reference_list_opt_out"
            WHERE "reference_list_opt_out"."creator" = "post"."creator"
              AND "reference_list_opt_out"."subjectUri" = ${listUri}
          )`
        : sql``
    const fetchLimit = limit + 1

    const res = await sql<{
      uri: string
      cid: string
      sortAt: string
    }>`
      SELECT p."uri", p."cid", p."sortAt" FROM (
        SELECT "subjectDid" FROM "list_item" WHERE "listUri" = ${listUri}
      ) AS member
      CROSS JOIN LATERAL (
        SELECT * FROM "post"
        WHERE "post"."creator" = member."subjectDid"
          ${cursorClause}
          ${sinceClause}
          ${optOutClause}
        ORDER BY "post"."sortAt" DESC, "post"."cid" DESC
        LIMIT ${fetchLimit}
      ) AS p
      ORDER BY p."sortAt" DESC, p."cid" DESC
      LIMIT ${fetchLimit}
    `.execute(db.db)

    const page = keyset.page(res.rows, limit)
    const firstItem = page.items[0]

    return {
      items: page.items.map((item) => ({ uri: item.uri, cid: item.cid })),
      cursor: page.cursor ?? exhaustedCursor(since),
      startCursor: firstItem ? keyset.packFromResult(firstItem) : undefined,
    }
  },
})

/**
 * A `since`-bounded request never reports exhaustion with an empty cursor: it
 * echoes `since`, a position the client can keep paginating below.
 */
const exhaustedCursor = (since: string) => since || undefined

/**
 * Rejects a `since` the keyset cannot unpack. Left to `paginate` it would raise
 * an xrpc error, which a Connect handler reports as an internal error.
 */
const assertValidSince = (keyset: TimeCidKeyset, since: string) => {
  if (!since) return
  try {
    keyset.unpack(since)
  } catch {
    throw new ConnectError('Malformed since cursor', Code.InvalidArgument)
  }
}

/**
 * Closes out a timeline page the way the standard route does: an empty page
 * ends at `since`, an over-full page cursors on its last item, and own posts
 * past their separate cap keep paginating even when the page was not full.
 */
const finishTimelinePage = <R extends SortableRow, I>(
  keyset: TimeCidKeyset,
  page: { items: R[]; cursor?: string },
  toItem: (row: R) => I,
  since: string,
  selfHasMore: boolean,
) => {
  if (page.items.length === 0) {
    return { items: [] as I[], cursor: exhaustedCursor(since) }
  }
  const items = page.items.map(toItem)
  const startCursor = keyset.packFromResult(page.items[0])

  // The combined results exceeded the requested limit.
  if (page.cursor) {
    return { items, cursor: page.cursor, startCursor }
  }

  // Own posts exceeded their separate cap, but the combined results did not exceed the requested limit.
  if (selfHasMore) {
    const lastItem = page.items.at(-1)
    assert(lastItem)
    return { items, cursor: keyset.packFromResult(lastItem), startCursor }
  }

  return { items, cursor: exhaustedCursor(since), startCursor }
}

// @NOTE does not support additional fields in the protos specific to author feeds
// and timelines. at the time of writing, hydration/view implementations do not rely on them.
const feedItemFromRow = (row: { postUri: string; uri: string }) => {
  return {
    uri: row.postUri,
    repost: row.uri === row.postUri ? undefined : row.uri,
  }
}

type CommunityQueryRow = CommunityPostRow & SortableRow & { uri: string }

type MergeEntry = SortableRow & { item: { uri: string; repost?: string } }

// Interleave community rows into an already-sorted standard skeleton by
// (sortAt DESC, cid DESC), slicing to limit. Community rows for surviving
// entries ride along so the caller never refetches them. `subjectRows` are
// the community posts that standard repost entries point at: they travel
// with the page but are never entries of their own, or the original post
// would be injected into a feed that only carried its repost.
const mergeWithCommunityRows = (
  standardEntries: MergeEntry[],
  communityRows: CommunityQueryRow[],
  limit: number,
  subjectRows: CommunityQueryRow[] = [],
) => {
  const communityByUri = new Map(
    [...communityRows, ...subjectRows].map((row) => [row.uri, row]),
  )
  const entries = [
    ...standardEntries,
    ...communityRows.map((row) => ({
      sortAt: row.sortAt,
      cid: row.cid,
      item: { uri: row.uri },
    })),
  ]
    .sort(bySortAtCidDesc)
    .slice(0, limit)
  const communityPosts = entries
    .map((m) => communityByUri.get(m.item.uri))
    .filter((row) => row !== undefined)
    .map((row) => communityPostFromRow(row))
  return { entries, communityPosts }
}

// Community posts authored by DIDs the actor follows, plus the actor's own,
// keyset-bounded to match the standard timeline pagination.
const getCommunityTimelineRows = async (
  db: Database,
  opts: {
    actorDid: string
    limit: number
    cursorClause: ReturnType<typeof sql>
  },
) => {
  const { actorDid, limit, cursorClause } = opts
  const res = await sql<CommunityQueryRow>`
    SELECT cp.* FROM (
      SELECT "subjectDid" FROM "follow" WHERE "creator" = ${actorDid}
      UNION SELECT ${actorDid}
    ) AS member
    CROSS JOIN LATERAL (
      SELECT * FROM "community_post"
      WHERE "community_post"."creator" = member."subjectDid"
        AND ${blackskyTier('community_post.space_uri')}
        AND "community_post"."moderation_flagged_at" IS NULL
        ${cursorClause}
      ORDER BY "community_post"."sortAt" DESC, "community_post"."cid" DESC
      LIMIT ${limit}
    ) AS cp
    ORDER BY cp."sortAt" DESC, cp."cid" DESC
    LIMIT ${limit}
  `.execute(db.db)
  return res.rows
}

// The actor's community posts, filtered per the author-feed type and
// keyset-bounded to match the standard author-feed pagination.
const getCommunityAuthorRows = async (
  db: Database,
  opts: {
    actorDid: string
    limit: number
    cursor?: string
    feedType: FeedType
  },
): Promise<CommunityQueryRow[]> => {
  const { actorDid, limit, cursor, feedType } = opts
  const { ref } = db.db.dynamic

  let builder = db.db
    .selectFrom('community_post')
    .selectAll()
    .where('creator', '=', actorDid)
    .where(blackskyTier('space_uri'))
    .where('moderation_flagged_at', 'is', null)

  if (feedType === FeedType.POSTS_WITH_MEDIA) {
    builder = builder.where(embedTypeFilter(MEDIA_EMBED_TYPES))
  } else if (feedType === FeedType.POSTS_WITH_VIDEO) {
    builder = builder.where(embedTypeFilter(VIDEO_EMBED_TYPES))
  } else if (feedType === FeedType.POSTS_NO_REPLIES) {
    builder = builder.where('replyParent', 'is', null)
  } else if (feedType === FeedType.POSTS_AND_AUTHOR_THREADS) {
    const space = blackskySpaceUri()
    builder = builder.where((eb) =>
      eb.or([
        eb('replyParent', 'is', null),
        eb('replyRoot', 'like', `at://${actorDid}/%`),
        ...(space ? [eb('replyRoot', 'like', `${space}/${actorDid}/%`)] : []),
      ]),
    )
  }

  const keyset = new TimeCidKeyset(
    ref('community_post.sortAt'),
    ref('community_post.cid'),
  )
  builder = paginate(builder, { limit, cursor, keyset, tryIndex: true })

  const rows = await builder.execute()
  return rows as unknown as CommunityQueryRow[]
}

// The community posts that public repost feed items on a page point at. A
// public repost can only name a legacy post, so rows in a space never qualify.
const getCommunitySubjectRows = async (
  db: Database,
  uris: string[],
): Promise<CommunityQueryRow[]> => {
  if (uris.length === 0) return []
  const rows = await db.db
    .selectFrom('community_post')
    .selectAll()
    .where('uri', 'in', [...new Set(uris)])
    .where('space_uri', 'is', null)
    .where('moderation_flagged_at', 'is', null)
    .execute()
  return rows as unknown as CommunityQueryRow[]
}

// A public repost only ever counts when it names a stub post; a space repost's
// subject was checked when it was projected.
const publicStubOrBlackskyRepost = (alias: string) => {
  const space = blackskySpaceUri()
  const publicStub = sql`(${sql.ref(`${alias}.space_uri`)} IS NULL AND ${sql.ref(`${alias}.subject`)} LIKE ${STUB_POST_LIKE})`
  return space
    ? sql`(${publicStub} OR ${sql.ref(`${alias}.space_uri`)} = ${space})`
    : publicStub
}

// Blacksky space reposts by the actor and the accounts they follow. Public
// reposts reach the timeline through feed_item; space reposts never do.
const getSpaceRepostTimelineEntries = async (
  db: Database,
  opts: {
    actorDid: string
    limit: number
    cursorClause: ReturnType<typeof sql>
  },
): Promise<{ entries: MergeEntry[]; rows: CommunityQueryRow[] }> => {
  const space = blackskySpaceUri()
  if (!space) return { entries: [], rows: [] }
  const { actorDid, limit, cursorClause } = opts
  const res = await sql<
    CommunityQueryRow & {
      repostUri: string
      repostCid: string
      repostSortAt: string
    }
  >`
    SELECT rp.uri AS "repostUri", rp.cid AS "repostCid", rp."sortAt" AS "repostSortAt", cp.*
    FROM (
      SELECT "subjectDid" FROM "follow" WHERE "creator" = ${actorDid}
      UNION SELECT ${actorDid}
    ) AS member
    CROSS JOIN LATERAL (
      SELECT * FROM repost
      WHERE repost.creator = member."subjectDid"
        AND repost.space_uri = ${space}
        ${cursorClause}
      ORDER BY repost."sortAt" DESC, repost.cid DESC
      LIMIT ${limit}
    ) AS rp
    JOIN community_post cp
      ON cp.uri = rp.subject
      AND ${blackskyTier('cp.space_uri')}
      AND cp.moderation_flagged_at IS NULL
    ORDER BY rp."sortAt" DESC, rp.cid DESC
    LIMIT ${limit}
  `.execute(db.db)
  return {
    entries: res.rows.map((row) => ({
      sortAt: row.repostSortAt,
      cid: row.repostCid,
      item: { uri: row.uri, repost: row.repostUri },
    })),
    rows: res.rows,
  }
}

// The actor's reposts of community posts, as merge entries keyed by the
// repost (its sortAt and cid drive the shared keyset cursor) and carrying
// the subject row. Read from `repost` rather than `feed_item` so the
// (creator, subject) index narrows the scan to this creator's reposts, and
// joined to the subject so deleted and flagged posts never consume the limit.
// The repost columns are aliased because community_post shares `uri`, `cid`
// and `sortAt` and node-postgres resolves duplicate names positionally.
const getCommunityRepostEntries = async (
  db: Database,
  opts: {
    actorDid: string
    limit: number
    cursor?: string
    feedType: FeedType
  },
): Promise<{ entries: MergeEntry[]; rows: CommunityQueryRow[] }> => {
  const { actorDid, limit, cursor, feedType } = opts
  if (
    feedType === FeedType.POSTS_WITH_MEDIA ||
    feedType === FeedType.POSTS_WITH_VIDEO
  ) {
    return { entries: [], rows: [] }
  }
  const { ref } = db.db.dynamic
  const keyset = new TimeCidKeyset(ref('rp.sortAt'), ref('rp.cid'))
  const cursorValues = keyset.unpack(cursor)
  const cursorClause = cursorValues
    ? sql`AND (rp."sortAt", rp.cid) < (${cursorValues.primary}, ${cursorValues.secondary})`
    : sql``
  const res = await sql<
    CommunityQueryRow & {
      repostUri: string
      repostCid: string
      repostSortAt: string
    }
  >`
    SELECT rp.uri AS "repostUri", rp.cid AS "repostCid", rp."sortAt" AS "repostSortAt", cp.*
    FROM repost rp
    JOIN community_post cp
      ON cp.uri = rp.subject
      AND ${blackskyTier('cp.space_uri')}
      AND cp.moderation_flagged_at IS NULL
    WHERE rp.creator = ${actorDid}
      AND ${publicStubOrBlackskyRepost('rp')}
      ${cursorClause}
    ORDER BY rp."sortAt" DESC, rp.cid DESC
    LIMIT ${limit}
  `.execute(db.db)
  return {
    entries: res.rows.map((row) => ({
      sortAt: row.repostSortAt,
      cid: row.repostCid,
      item: { uri: row.uri, repost: row.repostUri },
    })),
    rows: res.rows,
  }
}
