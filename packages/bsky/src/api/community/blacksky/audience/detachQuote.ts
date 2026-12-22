import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { assertAudienceEnabled } from './util.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.audience.detachQuote, {
    auth: ctx.authVerifier.standard,
    handler: async ({ input, auth }) => {
      assertAudienceEnabled()
      const { found } = await ctx.dataplane.setAudienceQuoteDetached({
        did: auth.credentials.iss,
        postUri: input.body.post,
        detached: input.body.detached,
      })
      if (!found) {
        throw new InvalidRequestError('Post not found', 'NotFound')
      }
      return { encoding: 'application/json' as const, body: {} }
    },
  })
}
