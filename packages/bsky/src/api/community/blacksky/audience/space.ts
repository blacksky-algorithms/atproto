import { AtUri, SpaceRef, isValidTid } from '@atproto/syntax'

export const AUDIENCE_SPACE_TYPE = 'community.blacksky.audience'

export const MUTUALS = 'mutuals'
export const CLOSE_FRIENDS = 'close-friends'
export const LISTS = 'lists'

export const AUDIENCES = [MUTUALS, CLOSE_FRIENDS, LISTS] as const

/** The audiences an owner shares a space with. Any other space is theirs alone. */
export const SHARED_AUDIENCES: readonly string[] = [MUTUALS, CLOSE_FRIENDS]

/**
 * What a space is for: posts for the owner's mutuals or for their close
 * friends, or the lists only the owner reads.
 */
export type Audience = (typeof AUDIENCES)[number]

export type AudienceSpaceRef = {
  uri: string
  did: string
  audience: Audience
}

// A space made after one was deleted has a key of its own: the audience, then a TID.
const audienceOfKey = (skey: string): Audience | null =>
  AUDIENCES.find(
    (audience) =>
      skey === audience ||
      (skey.startsWith(`${audience}-`) &&
        isValidTid(skey.slice(audience.length + 1))),
  ) ?? null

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

/** Whether `uri` names one record in an audience space, and nothing besides. */
export const namesAudienceRecord = (uri: string): boolean => {
  try {
    const at = new AtUri(uri)
    return (
      !!at.authorDid &&
      !at.hash &&
      at.toString() === uri &&
      !!parseAudienceSpace(`at:space/${at.spaceDid}/${at.spaceType}/${at.skey}`)
    )
  } catch {
    return false
  }
}

/** A service reference: a DID and the id of a service in its document. */
export const isServiceRef = (value: string): boolean =>
  /^did:[a-z]+:[A-Za-z0-9._:%-]+#[A-Za-z0-9._-]+$/.test(value)
