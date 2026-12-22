import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { isServiceRef, parseAudienceSpace } from './space.js'
import { assertAudienceEnabled, spaceViewBody } from './util.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.audience.ensure, {
    auth: ctx.authVerifier.standard,
    handler: async ({ input, auth }) => {
      assertAudienceEnabled()
      const { space: uri, managingApp } = input.body
      const space = parseAudienceSpace(uri)
      if (!space || space.did !== auth.credentials.iss) {
        throw new InvalidRequestError(
          'Not an audience space of this account',
          'InvalidSpace',
        )
      }
      if (!isServiceRef(managingApp)) {
        throw new InvalidRequestError(
          'managingApp must name a service of a DID',
          'InvalidSpace',
        )
      }
      const res = await ctx.dataplane.ensureAudienceSpace({
        did: space.did,
        uri: space.uri,
        audience: space.audience,
        managingApp,
      })
      if (res.takenDown) {
        throw new InvalidRequestError(
          'The current audience space of this account is taken down',
        )
      }
      if (!res.space) {
        throw new InvalidRequestError(
          'This space was replaced and cannot be used again',
          'RetiredSpace',
        )
      }
      return {
        encoding: 'application/json' as const,
        body: spaceViewBody(res.space),
      }
    },
  })
}
