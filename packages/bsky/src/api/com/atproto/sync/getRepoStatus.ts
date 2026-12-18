import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { com } from '../../../../lexicons/index.js'

export default function (server: Server, ctx: AppContext) {
  server.add(com.atproto.sync.getRepoStatus, {
    handler: async ({ params }) => {
      const { did } = params
      const {
        actors: [actor],
      } = await ctx.dataplane.getActors({
        dids: [did],
        skipCacheForDids: [did],
      })
      if (!actor?.exists) {
        throw new InvalidRequestError(
          `Could not find repo for DID: ${did}`,
          'RepoNotFound',
        )
      }
      const status = actor.upstreamStatus
      const active = !status || status === 'active'
      return {
        encoding: 'application/json' as const,
        body: active ? { did, active } : { did, active, status },
      }
    },
  })
}
