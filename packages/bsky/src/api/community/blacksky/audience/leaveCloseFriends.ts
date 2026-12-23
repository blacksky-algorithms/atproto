import type { Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { assertAudienceEnabled } from './util.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.audience.leaveCloseFriends, {
    auth: ctx.authVerifier.standard,
    handler: async ({ input, auth }) => {
      assertAudienceEnabled()
      // The answer never says whether the caller was a close friend.
      await ctx.dataplane.setAudienceLeft({
        did: auth.credentials.iss,
        ownerDid: input.body.actor,
        left: input.body.left,
      })
      return { encoding: 'application/json' as const, body: {} }
    },
  })
}
