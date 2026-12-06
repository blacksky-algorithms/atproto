import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { isCommunityUri } from '../membership-guard.js'
import { viewableBlackskySpace } from '../tenant-gate.js'
import { toSpaceThreadBody } from '../views/spaceViews.js'
import { buildCommunityThread } from './communityThread.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.feed.getCommunityThread, {
    auth: ctx.authVerifier.standard,
    handler: async ({ params, auth, req }) => {
      const viewer = auth.credentials.iss
      if (!isCommunityUri(params.anchor)) {
        throw new InvalidRequestError(
          'Anchor is not a community post',
          'InvalidRequest',
        )
      }
      const labelers = ctx.reqLabelers(req)
      const hydrateCtx = await ctx.hydrator.createContext({
        labelers,
        viewer,
      })
      const { body, headers } = await buildCommunityThread(
        ctx,
        hydrateCtx,
        params,
        viewer,
        await viewableBlackskySpace(ctx, viewer),
      )
      return {
        encoding: 'application/json' as const,
        body: toSpaceThreadBody(body) as any,
        ...(headers ? { headers } : {}),
      }
    },
  })
}
