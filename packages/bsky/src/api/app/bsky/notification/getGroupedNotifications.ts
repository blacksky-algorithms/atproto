import { createHash } from 'node:crypto'
import { performance } from 'node:perf_hooks'
import { dedupeStrs, mapDefined } from '@atproto/common'
import {
  type AtUriString,
  type DatetimeString,
  type DidString,
  asDatetimeString,
} from '@atproto/lex-schema'
import { AtUri } from '@atproto/syntax'
import type { Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import type {
  HydrateCtxWithViewer,
  HydrationState,
} from '../../../../hydration/hydrator.js'
import { app, community } from '../../../../lexicons/index.js'
import {
  type HydrationFnInput,
  type PresentationFnInput,
  type RulesFnInput,
  type SkeletonFnInput,
  createPipeline,
} from '../../../../pipeline.js'
import { NotificationFeed } from '../../../../proto/bsky_pb.js'
import { events } from '../../../../telemetry/events.js'
import { uriToAuthorDid, uriToDid } from '../../../../util/uris.js'
import type { Views } from '../../../../views/index.js'
import { isPostRecordType } from '../../../../views/types.js'
import { wantsAudiences } from '../../../community/blacksky/audience/util.js'
import { isCommunityUri } from '../../../community/blacksky/membership-guard.js'
import { canViewSpace } from '../../../community/blacksky/tenant-gate.js'
import { resHeaders } from '../../../util.js'
import { NOTIFICATION_REASON } from './constants.js'
import { classifyNotificationDomain } from './domain.js'
import {
  type NotificationGroup,
  type NotificationItem,
  buildNotificationItem,
  getGroupingAlgorithm,
  parseRawNotification,
} from './grouping/grouping.js'
import {
  compareNotificationGroupsNewestFirst,
  isNotificationRead,
} from './grouping/shared.js'
import { buildSpotlight } from './grouping/spotlight.js'
import {
  type NotificationListMode,
  type PreferenceFilters,
  getPreferenceFilters,
} from './listNotifications.js'
import {
  delayCursor,
  shouldFilterForNeedsReview,
  shouldFilterHiddenThreadTag,
  shouldFilterReplyByThreadgate,
} from './util.js'

export const getNextRawLimit = (
  itemsFetched: number,
  groupsBuilt: number,
  groupsNeeded: number,
  minRawLimit: number,
  maxRawItems: number,
): number => {
  // How many raw items we still can fetch until hit the max.
  const remainingItems = maxRawItems - itemsFetched
  if (remainingItems <= 0) return 0

  // Defensive fallback to avoid a division by 0 later.
  // This is for the scenario where fetched items but couldn't build any groups with them
  // (let's say all notifications are missing data and are filtered out, shouldn't happen in practice).
  if (groupsBuilt === 0) return Math.min(minRawLimit, remainingItems)

  // How many groups still to be built - note that we might still fit items into existing groups.
  const groupsMissing = Math.max(0, groupsNeeded - groupsBuilt)

  const averagePerGroup = itemsFetched / groupsBuilt

  // Estimate additional raw notifications from the average group size.
  const estimatedRawItems = Math.ceil(averagePerGroup * groupsMissing)

  // Keep the estimate above the minimum batch and within the total raw-item budget.
  return Math.min(remainingItems, Math.max(minRawLimit, estimatedRawItems))
}

export default function (server: Server, ctx: AppContext) {
  server.add(app.bsky.notification.getGroupedNotifications, {
    auth: ctx.authVerifier.standard,
    handler: async ({ params, auth, req }) => {
      const viewer = auth.credentials.iss
      const features = ctx.featureGatesClient.scope(
        ctx.featureGatesClient.parseUserContextFromHandler({ viewer, req }),
      )
      const labelers = ctx.reqLabelers(req)
      const hydrateCtx = await ctx.hydrator.createContext({
        xrpcEndpoint: app.bsky.notification.getGroupedNotifications.$lxm,
        labelers,
        viewer,
        features,
        audiences: wantsAudiences(req, viewer),
        audienceQuotes: true,
      })
      const body = await runGroupedNotificationList(
        { ...params, hydrateCtx },
        ctx,
        'public-only',
      )
      return {
        encoding: 'application/json',
        headers: resHeaders({ labelers: hydrateCtx.labelers }),
        body,
      }
    },
  })
}

/**
 * The grouped pipeline shared by the standard endpoint and the
 * community.blacksky variant. 'public-only' never reads a space record;
 * 'authorized-union' adds every space the viewer may read, with space posts
 * presented as community.blacksky.feed.defs#spacePostView.
 */
export async function runGroupedNotificationList(
  params: Omit<Params, 'mode' | 'seenAt'>,
  ctx: Context,
  mode: NotificationListMode,
) {
  const getGroupedNotifications = createPipeline(
    skeleton,
    hydration,
    rules,
    presentation,
  )
  const lastSeenRes = await ctx.hydrator.dataplane.getNotificationSeen({
    actorDid: params.hydrateCtx.viewer,
  })
  const seenAt = lastSeenRes.timestamp
    ? asDatetimeString(lastSeenRes.timestamp.toJson() as string)
    : undefined
  return await getGroupedNotifications({ ...params, seenAt, mode }, ctx)
}

const skeleton = async (
  input: SkeletonFnInput<Context, Params>,
): Promise<SkeletonState> => {
  const { ctx, params } = input
  const now = Date.now()
  const feed = normalizeFeed(params.feed)
  const seenAt = params.seenAt ? Date.parse(params.seenAt) : undefined
  const delayedCursor = delayCursor(undefined, ctx.cfg.notificationsDelayMs)
  let cursor = params.cursor
  if (!cursor || Date.parse(cursor) > Date.parse(delayedCursor)) {
    cursor = delayedCursor
  }

  const items: NotificationItem[] = []
  let groups: NotificationGroup[] = []
  let nextCursor: string | undefined
  let itemsFetched = 0
  let dataplaneFetches = 0
  let rawLimit = ctx.cfg.notificationsV2MinRawLimit
  const algorithm = ctx.cfg.notificationsV2Algorithm
  const { createGroupBuilder, splitBursts } = getGroupingAlgorithm(algorithm)
  const buildGroups = createGroupBuilder(params.limit, now, seenAt, feed)
  const viewer = params.hydrateCtx.viewer
  const prefFilters = await getPreferenceFilters(ctx.hydrator, viewer)
  const spaceAccess = new Map<string, Promise<boolean>>()
  const audiences = !!params.hydrateCtx.audience
  const allowed = async (notification: {
    uri: string
    reasonSubject?: string
  }): Promise<boolean> => {
    const domain = classifyNotificationDomain(notification)
    if (domain.type === 'public') return true
    if (domain.type === 'audience') return audiences
    if (domain.type === 'invalid' || params.mode !== 'authorized-union') {
      return false
    }
    let decision = spaceAccess.get(domain.spaceUri)
    if (!decision) {
      decision = canViewSpace(ctx, domain.spaceUri, viewer).catch(() => false)
      spaceAccess.set(domain.spaceUri, decision)
    }
    return decision
  }

  for (
    let fetches = 0;
    fetches < ctx.cfg.notificationsV2MaxFetches;
    fetches++
  ) {
    const response = await ctx.hydrator.dataplane.getNotificationsV2({
      actorDid: viewer,
      feed,
      cursor,
      limit: rawLimit,
      includeSpaceNotifications: params.mode === 'authorized-union',
      includeAudienceNotifications: audiences,
    })
    dataplaneFetches++
    itemsFetched += response.notifications.length

    const firstNewItem = items.length
    for (const notification of response.notifications) {
      const notif = parseRawNotification(notification)
      if (!notif) continue
      if (prefFilters.disabledReasons.has(preferenceReason(notif.reason))) {
        continue
      }
      if (!(await allowed(notif))) continue
      const uri = notif.uri
      // The author, not the uri's authority: a space record's authority is
      // the space.
      const actorDid = uriToAuthorDid(uri)
      const indexedAt = notif.indexedAt
      // Hashing keeps IDs within the lexicon's length limit for long record URIs.
      const id = createHash('sha256')
        .update(`${indexedAt}\0${uri}`)
        .digest('base64url')

      let groupingKey: string = notif.reasonSubject || uri
      if (notif.reason === NOTIFICATION_REASON.FOLLOW) {
        groupingKey = NOTIFICATION_REASON.FOLLOW
      }
      if (notif.reason === NOTIFICATION_REASON.SUBSCRIBED_POST) {
        groupingKey = NOTIFICATION_REASON.SUBSCRIBED_POST
      }

      items.push(buildNotificationItem(notif, id, groupingKey, actorDid))
    }

    const groupingStart = performance.now()
    const groupingResult = buildGroups(items.slice(firstNewItem))
    events.notificationGrouping({
      algorithm,
      durationMs: performance.now() - groupingStart,
    })
    groups = groupingResult.groups

    // After fetching a page from the dataplane and attempting to group, 2 situations can happen:
    // 1. The first unconsumed notification would create an additional group beyond params.limit.
    //    result.cursor points before that notification; use it so the next request processes it.
    // 2. Every fetched notification was consumed into the groups.
    //    result.cursor is undefined, so use response.cursor to fetch the next dataplane page.
    nextCursor = groupingResult.cursor ?? (response.cursor || undefined)

    const groupingFoundUnconsumedNotification =
      groupingResult.cursor !== undefined
    const dataplaneHasMoreNotifications = !!response.cursor
    const shouldContinueBuildingPage =
      !groupingFoundUnconsumedNotification && dataplaneHasMoreNotifications
    if (!shouldContinueBuildingPage) break

    cursor = response.cursor
    rawLimit = getNextRawLimit(
      itemsFetched,
      groups.length,
      params.limit,
      ctx.cfg.notificationsV2MinRawLimit,
      ctx.cfg.notificationsV2MaxRawItems,
    )
    if (rawLimit === 0) break
  }

  return {
    ...buildSpotlight(
      items,
      groups,
      nextCursor,
      params.limit,
      now,
      seenAt,
      splitBursts,
    ),
    itemsFetched,
    dataplaneFetches,
    hydrationDurationMs: 0,
    followsOnlyReasons: prefFilters.followsOnlyReasons,
  }
}

const hydration = async (
  input: HydrationFnInput<Context, Params, SkeletonState>,
) => {
  const hydrationStart = performance.now()
  const { ctx, params, skeleton } = input
  const notifs = skeleton.groups.flatMap((group) =>
    group.items.map((item) => item.raw),
  )

  // Optimization: instead of fetching known followers for all users in all notifications,
  // only fetch for the notifications type that want it (follow type), and only for the ones
  // that appear before truncation.
  const knownFollowersDids = dedupeStrs(
    skeleton.groups.flatMap((group) =>
      group.kind === NOTIFICATION_REASON.FOLLOW
        ? truncateRelatedViewsItems(
            group.items,
            ctx.cfg.notificationsV2MaxGroupItemsWithRelatedViews,
          ).map((item) => item.actorDid)
        : [],
    ),
  )

  const hydrated = await ctx.hydrator.hydrateGroupedNotifications(
    notifs,
    params.hydrateCtx,
    { knownFollowersDids },
  )
  skeleton.hydrationDurationMs = performance.now() - hydrationStart
  return hydrated
}

const rules = (
  input: RulesFnInput<Context, Params, SkeletonState>,
): SkeletonState => {
  const { ctx, params, skeleton, hydration } = input
  const seenAt = params.seenAt ? Date.parse(params.seenAt) : undefined
  const groups = mapDefined(
    skeleton.groups,
    (group): NotificationGroup | undefined => {
      const items = group.items.filter((item) => {
        const notif = item.raw
        const uri = notif.uri
        const did = item.actorDid
        if (
          ctx.views.viewerBlockExists(did, hydration) ||
          ctx.views.viewerMuteExists(did, hydration)
        ) {
          return false
        }
        if (isSubjectThreadMuted(notif.reasonSubject, hydration)) {
          return false
        }
        if (
          skeleton.followsOnlyReasons.has(preferenceReason(notif.reason)) &&
          !hydration.profileViewers?.get(did)?.following
        ) {
          return false
        }
        if (
          shouldFilterReplyByThreadgate(
            notif.reason,
            uri,
            params.hydrateCtx.viewer,
            hydration,
            ctx.views,
          )
        ) {
          return false
        }
        if (
          shouldFilterHiddenThreadTag(
            notif.reason,
            uri,
            did,
            hydration,
            ctx.cfg.threadTagsHide,
          )
        ) {
          return false
        }
        if (
          shouldFilterForNeedsReview(
            notif.reason,
            did,
            uri,
            hydration,
            ctx.views,
          )
        ) {
          return false
        }

        // After hydration, notificationAvailable checks whether each notification’s required records exist.
        // If its actor, post, repost, follow, or starter pack is missing or blocked, rules removes that notification from the returned group.
        return notificationAvailable(item, hydration, ctx.views)
      })

      const newest = items[0]
      const oldest = items.at(-1)

      // If it has no more elements, drop this group.
      if (!newest || !oldest) return

      // Filtering may remove notifications from this group; build a new group with only the remaining items and their updated metadata.
      return {
        ...group,
        id: newest.id,
        items,
        actorDids: items.map((item) => item.actorDid),
        itemCount: items.length,
        indexedAt: newest.raw.indexedAt,
        firstIndexedAt: oldest.raw.indexedAt,
        isRead: isNotificationRead(newest.raw.indexedAt, seenAt),
      }
    },
  )

  groups.sort(compareNotificationGroupsNewestFirst)

  return { ...skeleton, groups }
}

// Checks that the notification’s actor and required records exist and referenced posts aren’t viewer-blocked.
const notificationAvailable = (
  item: NotificationItem,
  state: HydrationState,
  views: Views,
): boolean => {
  const { raw: notif, actorDid } = item
  const uri = notif.uri
  const actor = state.actors?.get(actorDid)
  if (!actor) return false

  const postAvailable = (postUri: AtUriString) => {
    if (!state.posts?.get(postUri)) return false
    // Notifications can refer to a post itself (mentions) or to a like/repost of that post,
    // whose author is not necessarily the post author; matching URIs mean actorDid is the post author,
    // otherwise extract it from postUri.
    const postAuthorDid = postUri === uri ? actorDid : uriToAuthorDid(postUri)
    return (
      !!state.actors?.get(postAuthorDid) &&
      !views.viewerBlockExists(postAuthorDid, state)
    )
  }

  const starterPackAvailable = (starterPackUri: AtUriString) =>
    !!state.starterPacks?.get(starterPackUri) &&
    !!state.actors?.get(uriToDid(starterPackUri))

  switch (notif.reason) {
    case NOTIFICATION_REASON.LIKE: {
      const subjectUri = notif.reasonSubject
      if (!state.likes?.get(uri)) return false
      if (
        !isCommunityUri(subjectUri) &&
        new AtUri(subjectUri).collection === app.bsky.feed.generator.$type
      ) {
        return (
          !!state.feedgens?.get(subjectUri) &&
          !!state.actors?.get(uriToDid(subjectUri))
        )
      }
      return postAvailable(subjectUri)
    }
    case NOTIFICATION_REASON.REPOST:
      return !!state.reposts?.get(uri) && postAvailable(notif.reasonSubject)
    case NOTIFICATION_REASON.LIKE_VIA_REPOST:
    case NOTIFICATION_REASON.REPOST_VIA_REPOST: {
      const recordInfo =
        notif.reason === NOTIFICATION_REASON.LIKE_VIA_REPOST
          ? state.likes?.get(uri)
          : state.reposts?.get(uri)
      const postUri = state.reposts?.get(notif.reasonSubject)?.record.subject
        .uri
      return !!recordInfo && !!postUri && postAvailable(postUri)
    }
    case NOTIFICATION_REASON.FOLLOW:
    case NOTIFICATION_REASON.FOLLOW_BACK:
      return !!state.follows?.get(uri)
    case NOTIFICATION_REASON.REPLY:
      return (
        postAvailable(uri) && !!state.posts?.get(uri)?.record.reply?.parent.uri
      )
    case NOTIFICATION_REASON.QUOTE:
    case NOTIFICATION_REASON.MENTION:
    case NOTIFICATION_REASON.SUBSCRIBED_POST:
      return postAvailable(uri)
    case NOTIFICATION_REASON.VERIFIED:
    case NOTIFICATION_REASON.UNVERIFIED:
      // Both notifications survive deletion of the verification record.
      return true
    case NOTIFICATION_REASON.STARTERPACK_JOINED:
      return (
        !!actor.profile &&
        !!actor.profileCid &&
        starterPackAvailable(notif.reasonSubject)
      )
    case NOTIFICATION_REASON.CONTACT_MATCH:
      return !!actor.profile && !!actor.profileCid
    case NOTIFICATION_REASON.CLOSE_FRIEND_ADDED:
      // Listed only while the choice stands; its record is not the viewer's to read.
      return true
    default:
      return false
  }
}

const presentation = (
  input: PresentationFnInput<Context, Params, SkeletonState>,
): app.bsky.notification.getGroupedNotifications.$OutputBody => {
  const { ctx, params, skeleton, hydration } = input
  const defs = app.bsky.notification.getGroupedNotifications
  const groups = mapDefined(skeleton.groups, (group) =>
    ctx.views.notificationGroup(group, hydration),
  )

  const maxGroupItems = ctx.cfg.notificationsV2MaxGroupItemsWithRelatedViews

  // Build related profiles, records.
  const profileDids = new Set<DidString>()
  const recordUris = new Set<AtUriString>()
  for (const { kind } of groups) {
    if (
      defs.likeGroup.$isTypeOf(kind) ||
      defs.repostGroup.$isTypeOf(kind) ||
      defs.likeViaRepostGroup.$isTypeOf(kind) ||
      defs.repostViaRepostGroup.$isTypeOf(kind)
    ) {
      recordUris.add(kind.post)
      for (const item of truncateRelatedViewsItems(kind.items, maxGroupItems)) {
        profileDids.add(item.actor)
      }
    } else if (
      defs.multiPostLikeGroup.$isTypeOf(kind) ||
      defs.multiPostRepostGroup.$isTypeOf(kind) ||
      defs.multiPostLikeViaRepostGroup.$isTypeOf(kind) ||
      defs.multiPostRepostViaRepostGroup.$isTypeOf(kind)
    ) {
      profileDids.add(kind.actor)
      for (const item of truncateRelatedViewsItems(kind.items, maxGroupItems)) {
        recordUris.add(item.post)
      }
    } else if (defs.generatorLikeGroup.$isTypeOf(kind)) {
      recordUris.add(kind.generator)
      for (const item of truncateRelatedViewsItems(kind.items, maxGroupItems)) {
        profileDids.add(item.actor)
      }
    } else if (defs.followGroup.$isTypeOf(kind)) {
      for (const item of truncateRelatedViewsItems(kind.items, maxGroupItems)) {
        profileDids.add(item.actor)
        if (item.starterPack) recordUris.add(item.starterPack)
      }
    } else if (defs.subscribedPostGroup.$isTypeOf(kind)) {
      for (const item of truncateRelatedViewsItems(kind.items, maxGroupItems)) {
        profileDids.add(item.actor)
        recordUris.add(item.post)
        if (item.parent) recordUris.add(item.parent)
      }
    } else if (
      defs.replyNotification.$isTypeOf(kind) ||
      defs.quoteNotification.$isTypeOf(kind) ||
      defs.mentionNotification.$isTypeOf(kind)
    ) {
      recordUris.add(kind.post)
      if (kind.parent) recordUris.add(kind.parent)
    } else if (
      defs.followBackNotification.$isTypeOf(kind) ||
      defs.starterPackJoinedNotification.$isTypeOf(kind)
    ) {
      profileDids.add(kind.actor)
      if (kind.starterPack) recordUris.add(kind.starterPack)
    } else if (
      defs.verifiedNotification.$isTypeOf(kind) ||
      defs.unverifiedNotification.$isTypeOf(kind) ||
      defs.contactMatchNotification.$isTypeOf(kind) ||
      community.blacksky.notification.getGroupedNotifications.closeFriendAddedNotification.$isTypeOf(
        kind,
      )
    ) {
      profileDids.add(kind.actor)
    }
  }

  const body = {
    groups,
    relatedViews: [
      ...mapDefined([...profileDids], (did) => {
        const view = ctx.views.profileBasic(did, hydration)
        if (!view) return
        return app.bsky.actor.defs.profileViewBasic.$build(view)
      }),
      ...mapDefined([...recordUris], (uri) => {
        // A community post has no standard view: its author is not the uri
        // authority and the standard lexicon cannot hold its uri. The
        // community.blacksky handler builds a spacePostView for it instead.
        if (isCommunityUri(uri)) return
        const collection = new AtUri(uri).collection
        if (collection === app.bsky.feed.post.$type) {
          const view = ctx.views.maybePost(uri, hydration)
          if (!view) return
          return view
        } else if (collection === app.bsky.graph.starterpack.$type) {
          const view = ctx.views.starterPackBasic(uri, hydration)
          if (!view) return
          return app.bsky.graph.defs.starterPackViewBasic.$build(view)
        } else if (collection === app.bsky.feed.generator.$type) {
          const view = ctx.views.feedGenerator(uri, hydration)
          if (!view) return
          return app.bsky.feed.defs.generatorView.$build(view)
        }
      }),
    ],
    cursor: skeleton.cursor,
    seenAt: params.seenAt,
  }

  events.groupedNotifications({
    itemsFetched: skeleton.itemsFetched,
    itemsReturned: groups.reduce((count, group) => count + group.count, 0),
    dataplaneFetches: skeleton.dataplaneFetches,
    hydrationDurationMs: skeleton.hydrationDurationMs,
  })

  return body
}

const truncateRelatedViewsItems = <T extends unknown[]>(
  items: T,
  maxItems: number,
): T[number][] => items.slice(0, maxItems)

const normalizeFeed = (feed: string): NotificationFeed => {
  switch (feed) {
    case 'people-i-follow':
      return NotificationFeed.PEOPLE_I_FOLLOW
    case 'conversations':
      return NotificationFeed.CONVERSATIONS
    case 'followers':
      return NotificationFeed.FOLLOWERS
    case 'activity':
      return NotificationFeed.ACTIVITY
    default:
      return NotificationFeed.ALL
  }
}

type Context = AppContext

type Params = app.bsky.notification.getGroupedNotifications.$Params & {
  hydrateCtx: HydrateCtxWithViewer
  seenAt?: DatetimeString
  mode: NotificationListMode
}

type SkeletonState = {
  groups: NotificationGroup[]
  cursor?: string
  itemsFetched: number
  dataplaneFetches: number
  hydrationDurationMs: number
  followsOnlyReasons: PreferenceFilters['followsOnlyReasons']
}

// Preferences know no follow-back: it is a follow for every setting.
const preferenceReason = (reason: string) =>
  reason === NOTIFICATION_REASON.FOLLOW_BACK
    ? NOTIFICATION_REASON.FOLLOW
    : reason

// Thread mutes are keyed by the subject's thread root.
const isSubjectThreadMuted = (
  reasonSubject: string | undefined,
  hydration: HydrationState,
): boolean => {
  if (!reasonSubject) return false
  // A via-repost subject is the repost; the thread is the reposted post's.
  const subjectUri = (hydration.reposts?.get(reasonSubject as AtUriString)
    ?.record.subject.uri ?? reasonSubject) as AtUriString
  const subjectPost = hydration.posts?.get(subjectUri)
  const rootUri =
    subjectPost && isPostRecordType(subjectPost.record)
      ? (subjectPost.record.reply?.root.uri ?? subjectUri)
      : subjectUri
  return !!hydration.threadMutes?.get(rootUri)
}
