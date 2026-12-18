import { SpaceRef, isValidTid } from '@atproto/syntax'

export const AUDIENCE_SPACE_TYPE = 'community.blacksky.audience'

export type Audience = 'mutuals'

export type AudienceSpaceRef = {
  uri: string
  did: string
  audience: Audience
}

const audienceOfKey = (skey: string): Audience | null => {
  if (skey === 'mutuals') return 'mutuals'
  const [audience, tid, ...rest] = skey.split('-')
  return audience === 'mutuals' && rest.length === 0 && isValidTid(tid)
    ? 'mutuals'
    : null
}

/** An audience space named by its exact space-ref, or null. */
export const parseAudienceSpace = (uri: string): AudienceSpaceRef | null => {
  let ref: SpaceRef
  try {
    ref = SpaceRef.parse(uri)
  } catch {
    return null
  }
  if (ref.spaceType !== AUDIENCE_SPACE_TYPE) return null
  const audience = audienceOfKey(ref.skey)
  return audience && { uri, did: ref.spaceDid, audience }
}

/** A service reference: a DID and the id of a service in its document. */
export const isServiceRef = (value: string): boolean =>
  /^did:[a-z]+:[A-Za-z0-9._:%-]+#[A-Za-z0-9._-]+$/.test(value)
