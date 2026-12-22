import { mapDefined } from '@atproto/common'
import type { DidString } from '@atproto/lex-schema'
import type { Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { resHeaders } from '../../../util.js'
import { assertAudienceEnabled } from './util.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.audience.getMutuals, {
    auth: ctx.authVerifier.standard,
    handler: async ({ params, auth, req }) => {
      assertAudienceEnabled()
      const viewer = auth.credentials.iss
      const page = await ctx.dataplane.getAudienceMutuals({
        did: viewer,
        limit: params.limit,
        cursor: params.cursor,
        query: params.q,
      })
      const labelers = ctx.reqLabelers(req)
      const hydrateCtx = await ctx.hydrator.createContext({ labelers, viewer })
      const dids = page.dids as DidString[]
      const profiles = await ctx.hydrator.hydrateProfiles(dids, hydrateCtx)
      return {
        encoding: 'application/json' as const,
        body: {
          mutuals: mapDefined(dids, (did) => ctx.views.profile(did, profiles)),
          cursor: page.cursor || undefined,
          count: page.count,
        },
        headers: resHeaders({ labelers: hydrateCtx.labelers }),
      }
    },
  })
}
