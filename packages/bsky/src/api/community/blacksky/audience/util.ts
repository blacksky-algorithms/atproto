import { type DidString, normalizeDatetimeAlways } from '@atproto/syntax'
import {
  AuthRequiredError,
  MethodNotImplementedError,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import type { community } from '../../../../lexicons/index.js'
import { audienceEnabled } from './config.js'

export const assertAudienceEnabled = () => {
  if (!audienceEnabled()) {
    throw new MethodNotImplementedError('Audiences are not offered here')
  }
}

export const verifyServiceToken = async (
  ctx: AppContext,
  reqCtx: Parameters<AppContext['authVerifier']['verifyServiceJwt']>[0],
  allowed: { iss: string[]; aud: string[] },
) => {
  const { iss, aud } = await ctx.authVerifier.verifyServiceJwt(reqCtx, {
    aud: null,
    iss: allowed.iss,
  })
  if (!allowed.aud.includes(aud)) {
    throw new AuthRequiredError(
      'jwt audience does not match service did',
      'BadJwtAudience',
    )
  }
  return { credentials: { type: 'standard' as const, iss, aud } }
}

export const spaceViewBody = (space: {
  uri: string
  did: string
  audience: string
  managingApp: string
  createdAt: string
}): community.blacksky.audience.defs.SpaceView => ({
  space: space.uri,
  did: space.did as DidString,
  audience: space.audience,
  managingApp: space.managingApp,
  createdAt: normalizeDatetimeAlways(space.createdAt),
})
