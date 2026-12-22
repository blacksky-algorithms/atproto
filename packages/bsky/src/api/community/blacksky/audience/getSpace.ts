import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { assertAudienceEnabled, spaceViewBody } from './util.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.audience.getSpace, {
    auth: ctx.authVerifier.standard,
    handler: async ({ params, auth }) => {
      assertAudienceEnabled()
      const { space } = await ctx.dataplane.getAudienceSpace({
        did: params.actor,
        audience: params.audience,
        viewerDid: auth.credentials.iss,
      })
      if (!space) {
        throw new InvalidRequestError('Space not found', 'NotFound')
      }
      return {
        encoding: 'application/json' as const,
        body: spaceViewBody(space),
      }
    },
  })
}
