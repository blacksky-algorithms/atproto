import type { DidString } from '@atproto/syntax'
import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { app } from '../../../../lexicons/index.js'
import {
  type HydrationFnInput,
  type PresentationFnInput,
  type SkeletonFnInput,
  createPipeline,
  noRules,
} from '../../../../pipeline.js'
import { wantsAudiences } from '../../../community/blacksky/audience/util.js'
import { canViewSpace } from '../../../community/blacksky/tenant-gate.js'

export type NotificationCountMode = 'public-only' | 'authorized-union'

export default function (server: Server, ctx: AppContext) {
  server.add(app.bsky.notification.getUnreadCount, {
    auth: ctx.authVerifier.standard,
    handler: async ({ auth, params, req }) => {
      const viewer = auth.credentials.iss
      const result = await runNotificationCount(
        { ...params, viewer, audiences: wantsAudiences(req, viewer) },
        ctx,
        'public-only',
      )
      return {
        encoding: 'application/json',
        body: result,
      }
    },
  })
}

export async function runNotificationCount(
  params: Omit<Params, 'mode'>,
  ctx: AppContext,
  mode: NotificationCountMode,
) {
  const getUnreadCount = createPipeline(
    skeleton,
    hydration,
    noRules,
    presentation,
  )
  return await getUnreadCount({ ...params, mode }, ctx)
}

const skeleton = async (
  input: SkeletonFnInput<Context, Params>,
): Promise<SkeletonState> => {
  const { params, ctx } = input
  if (params.seenAt) {
    throw new InvalidRequestError('The seenAt parameter is unsupported')
  }
  let allowedSpaceUris: string[] = []
  if (params.mode === 'authorized-union') {
    const candidates = await ctx.hydrator.dataplane.getUnreadNotificationSpaces(
      {
        actorDid: params.viewer,
      },
    )
    const spaces = [...new Set(candidates.spaces.map((item) => item.spaceUri))]
    const decisions = await Promise.all(
      spaces.map(async (spaceUri) => ({
        spaceUri,
        allowed: await canViewSpace(ctx, spaceUri, params.viewer).catch(
          () => false,
        ),
      })),
    )
    allowedSpaceUris = decisions
      .filter((decision) => decision.allowed)
      .map((decision) => decision.spaceUri)
  }
  const res = await ctx.hydrator.dataplane.getUnreadNotificationCount({
    actorDid: params.viewer,
    allowedSpaceUris,
    includeAudienceNotifications: !!params.audiences,
  })
  return {
    count: res.count,
  }
}

const hydration = async (
  _input: HydrationFnInput<Context, Params, SkeletonState>,
) => {
  return {}
}

const presentation = (
  input: PresentationFnInput<Context, Params, SkeletonState>,
) => {
  const { skeleton } = input
  return { count: skeleton.count }
}

type Context = AppContext

type Params = app.bsky.notification.getUnreadCount.$Params & {
  viewer: DidString
  mode: NotificationCountMode
  /** Also what the viewer may be told of in audience spaces. */
  audiences?: boolean
}

type SkeletonState = {
  count: number
}
