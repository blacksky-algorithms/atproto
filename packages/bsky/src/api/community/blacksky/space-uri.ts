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
