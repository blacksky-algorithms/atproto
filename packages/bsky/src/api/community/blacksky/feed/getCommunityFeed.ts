import type { AtIdentifierString } from '@atproto/lex-schema'
import {
  AuthRequiredError,
  InvalidRequestError,
  type Server,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { communityPostsEnabled } from '../membership-guard.js'
import { isSpaceRecordUri } from '../space-uri.js'
import { viewableBlackskySpace } from '../tenant-gate.js'
import {
  buildCommunityPostView,
  isBlockedForViewer,
  isMutedForViewer,
} from '../views/communityPostView.js'
import { toSpaceFeedViewPost } from '../views/spaceViews.js'
import { buildReplyContext } from './mergedCommunityItems.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.feed.getCommunityFeed, {
    auth: ctx.authVerifier.standard,
    handler: async ({ params, auth, req }) => {
      const requesterDid = auth.credentials.iss
      if (!communityPostsEnabled()) {
        throw new AuthRequiredError(
          'Community posts are not available',
          'MembershipRequired',
        )
      }
      const { isMember } = await ctx.dataplane.checkCommunityMembership({
        did: requesterDid,
      })
      if (!isMember) {
        throw new AuthRequiredError(
          'Must be a Blacksky community member',
          'MembershipRequired',
        )
      }
      let actorDid = params.actor
      if (!actorDid.startsWith('did:')) {
        const resolved = await ctx.idResolver.handle.resolve(actorDid)
        if (!resolved) {
          throw new InvalidRequestError('Actor not found')
        }
        actorDid = resolved as AtIdentifierString
      }
      const res = await ctx.dataplane.getCommunityFeedByActor({
        actorDid,
        limit: params.limit,
        cursor: params.cursor,
      })
      const labelers = ctx.reqLabelers(req)
      const hydrateCtx = await ctx.hydrator.createContext({
        labelers,
        viewer: requesterDid,
      })
      const helperCtx = ctx
      const preAuthorized = await viewableBlackskySpace(ctx, requesterDid)
      const hydratedPosts = await Promise.all(
        res.posts.map((post) =>
          buildCommunityPostView(
            helperCtx as any,
            hydrateCtx,
            post as any,
            0,
            requesterDid,
            undefined,
            preAuthorized,
          ),
        ),
      )
      const feed = (
        await Promise.all(
          res.posts.map(async (row: any, i: number) => {
            const post = hydratedPosts[i]
            if (!post || isBlockedForViewer(post) || isMutedForViewer(post)) {
              return null
            }
            const reply = await buildReplyContext(
              helperCtx,
              hydrateCtx,
              row,
              requesterDid,
              preAuthorized,
            )
            const item = reply ? { post, reply } : { post }
            return isSpaceRecordUri(row.uri) ? toSpaceFeedViewPost(item) : item
          }),
        )
      ).filter(Boolean)
      return {
        encoding: 'application/json' as const,
        body: { cursor: res.cursor || undefined, feed } as any,
      }
    },
  })
}
