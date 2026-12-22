import { subsystemLogger } from '@atproto/common'
import {
  InvalidRequestError,
  type Server,
  createServiceJwt,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import { audienceSyncer } from './config.js'
import { isServiceRef, parseAudienceSpace } from './space.js'
import { assertAudienceEnabled, spaceViewBody } from './util.js'

const REFRESH_METHOD = 'community.blacksky.internal.spaceRefresh'
const REFRESH_TIMEOUT_MS = 2000

const log = subsystemLogger('bsky:audience')

// The syncer lists the spaces again by itself, so a space it is not told of
// here is only found later.
const tellSyncer = async (ctx: AppContext) => {
  const syncer = audienceSyncer()
  if (!syncer) return
  try {
    const token = await createServiceJwt({
      iss: ctx.cfg.serverDid,
      aud: syncer.did,
      lxm: REFRESH_METHOD,
      keypair: ctx.signingKey,
    })
    const res = await fetch(
      new URL('/internal/v1/spaces/refresh', syncer.url),
      {
        method: 'POST',
        headers: { authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(REFRESH_TIMEOUT_MS),
        redirect: 'error',
      },
    )
    await res.body?.cancel()
    if (!res.ok) throw new Error(`the syncer answered ${res.status}`)
  } catch (err) {
    log.warn({ err }, 'the syncer was not told of a new audience space')
  }
}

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
      if (res.created) await tellSyncer(ctx)
      return {
        encoding: 'application/json' as const,
        body: spaceViewBody(res.space),
      }
    },
  })
}
