import {
  AtUri,
  type DidString,
  type SpaceAtUriString,
  SpaceRef,
  type SpaceRefString,
  isSpaceAtUriString,
  isSpaceRefString,
} from '@atproto/syntax'

export const isSpaceRecordUri = (uri: unknown): uri is SpaceAtUriString =>
  isSpaceAtUriString(uri) && !isSpaceRefString(uri)

export const spaceOfRecordUri = (uri: unknown): SpaceRefString | null =>
  isSpaceRecordUri(uri) ? SpaceRef.for(uri).toString() : null

// Authorship comes from the URI's own author segment, never from the space DID
// or a repo the URI was fetched from.
export const spaceRecordAuthor = (uri: unknown): DidString | null =>
  isSpaceRecordUri(uri) ? (new AtUri(uri).authorDid ?? null) : null

// Read per call, not at boot: the space is created against a running appview.
export const blackskySpaceUri = (): SpaceRefString | null => {
  const uri = process.env.BLACKSKY_SPACE_URI
  return isSpaceRefString(uri) ? uri : null
}

export const BLACKSKY_LABELER_DID = 'did:plc:d2mkddsbmnrgr3domzg5qexf'

export const blackskySpaceLabelerDids = (): string[] => {
  const dids = (process.env.BLACKSKY_SPACE_LABELER_DIDS ?? '')
    .split(',')
    .map((did) => did.trim())
    .filter(Boolean)
  return dids.length ? dids : [BLACKSKY_LABELER_DID]
}
