import type { DatetimeString } from '@atproto/lex-schema'
import type { Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { audienceBlockedApps } from './config.js'
import { appMayRead } from './decide.js'
import { assertAudienceEnabled } from './util.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.audience.listApps, {
    auth: ctx.authVerifier.standard,
    handler: async ({ params, auth }) => {
      assertAudienceEnabled()
      const page = await ctx.dataplane.listAudienceApps({
        did: auth.credentials.iss,
        limit: params.limit,
        cursor: params.cursor,
      })
      const blockedApps = audienceBlockedApps()
      // The owner's rule may have changed since the app last asked.
      const grantedAt = new Map<string, string>()
      for (const { clientId, allowedAt, appsJson } of page.apps) {
        if (!appMayRead(appsJson, clientId, blockedApps)) continue
        const earliest = grantedAt.get(clientId)
        if (!earliest || allowedAt < earliest) {
          grantedAt.set(clientId, allowedAt)
        }
      }
      return {
        encoding: 'application/json' as const,
        body: {
          apps: [...grantedAt].map(([clientId, at]) => ({
            clientId,
            grantedAt: at as DatetimeString,
          })),
          cursor: page.cursor || undefined,
        },
      }
    },
  })
}
