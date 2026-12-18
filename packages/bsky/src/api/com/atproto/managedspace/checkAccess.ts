import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { com } from '../../../../lexicons/index.js'
import {
  audienceBlockedApps,
  audienceServiceFragment,
  audienceSyncerClientIds,
} from '../../../community/blacksky/audience/config.js'
import { decideAccess } from '../../../community/blacksky/audience/decide.js'
import { parseAudienceSpace } from '../../../community/blacksky/audience/space.js'
import { verifyServiceToken } from '../../../community/blacksky/audience/util.js'

const MAX_CLIENT_ID_LENGTH = 2048

export default function (server: Server, ctx: AppContext) {
  const audiences = () =>
    [...ctx.authVerifier.standardAudienceDids].flatMap((did) => [
      did,
      `${did}#${audienceServiceFragment()}`,
    ])

  const managedSpace = (uri: string) => {
    const space = parseAudienceSpace(uri)
    if (!space) {
      throw new InvalidRequestError('Not a space managed here', 'InvalidSpace')
    }
    return space
  }

  server.add(com.atproto.managedspace.checkAccess, {
    auth: (reqCtx) =>
      verifyServiceToken(ctx, reqCtx, {
        iss: [managedSpace(reqCtx.params.space).did],
        aud: audiences(),
      }),
    handler: async ({ params }) => {
      const space = managedSpace(params.space)
      const { repo, clientId } = params
      if (clientId && clientId.length > MAX_CLIENT_ID_LENGTH) {
        throw new InvalidRequestError('clientId is too long')
      }
      const facts = await ctx.dataplane.getAudienceAccessFacts({
        spaceUri: space.uri,
        repo,
        modDid: ctx.cfg.modServiceDid,
      })
      const answer = decideAccess(
        { spaceDid: space.did, repo, clientId },
        facts,
        {
          modDid: ctx.cfg.modServiceDid,
          syncerClientIds: audienceSyncerClientIds(),
          blockedApps: audienceBlockedApps(),
        },
      )
      if (facts.registered && (answer.currentWriter || clientId)) {
        await ctx.dataplane.recordAudienceAccess({
          spaceUri: space.uri,
          writerDid: answer.currentWriter ? repo : undefined,
          clientId,
          clientAllowed: answer.appAllowed,
        })
      }
      return {
        encoding: 'application/json' as const,
        body: { read: answer.read, write: answer.write },
      }
    },
  })
}
