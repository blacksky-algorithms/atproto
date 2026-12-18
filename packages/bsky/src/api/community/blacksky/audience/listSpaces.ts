import type { Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { audienceSyncerDids } from './config.js'
import { AUDIENCE_SPACE_TYPE } from './space.js'
import { verifyServiceToken } from './util.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.audience.listSpaces, {
    auth: (reqCtx) =>
      verifyServiceToken(ctx, reqCtx, {
        iss: audienceSyncerDids(),
        aud: [...ctx.authVerifier.standardAudienceDids],
      }),
    handler: async ({ params }) => {
      if (params.spaceType && params.spaceType !== AUDIENCE_SPACE_TYPE) {
        return { encoding: 'application/json' as const, body: { spaces: [] } }
      }
      const page = await ctx.dataplane.listAudienceSpaces({
        limit: params.limit,
        cursor: params.cursor,
        did: params.spaceDid,
      })
      return {
        encoding: 'application/json' as const,
        body: {
          spaces: page.uris.map((space) => ({ space })),
          cursor: page.cursor || undefined,
        },
      }
    },
  })
}
