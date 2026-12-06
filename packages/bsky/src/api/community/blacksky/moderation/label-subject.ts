import { AtUri, SPACE_URI_PREFIX } from '@atproto/syntax'
import { InvalidRequestError } from '@atproto/xrpc-server'
import {
  blackskySpaceUri,
  isSpaceRecordUri,
  spaceOfRecordUri,
} from '../space-uri.js'

const COMMUNITY_POST_COLLECTION = 'community.blacksky.feed.post'
const BSKY_POST_COLLECTION = 'app.bsky.feed.post'

type SubjectDataplane = {
  getCommunityPost: (req: {
    uri: string
    allowedSpaceUris?: string[]
  }) => Promise<{ post?: unknown }>
  getPostRecords: (req: {
    uris: string[]
  }) => Promise<{ records: Array<{ cid: string }> }>
}

export function assertPeerModLabelSubject(subjectUri: string): void {
  if (isSpaceRecordUri(subjectUri)) {
    if (
      new AtUri(subjectUri).collection !== BSKY_POST_COLLECTION ||
      spaceOfRecordUri(subjectUri) !== blackskySpaceUri()
    ) {
      throw new InvalidRequestError(
        'Subject must be a post in the Blacksky space',
        'InvalidSubject',
      )
    }
    return
  }
  if (subjectUri.startsWith(SPACE_URI_PREFIX)) {
    throw new InvalidRequestError(
      'Subject must be a space record, not a space',
      'InvalidSubject',
    )
  }
  const { collection } = new AtUri(subjectUri)
  if (
    collection !== COMMUNITY_POST_COLLECTION &&
    collection !== BSKY_POST_COLLECTION
  ) {
    throw new InvalidRequestError(
      'Subject must be a community or app.bsky post',
      'InvalidSubject',
    )
  }
}

export async function assertLabelSubjectExists(
  dataplane: SubjectDataplane,
  subjectUri: string,
): Promise<void> {
  assertPeerModLabelSubject(subjectUri)
  const space = spaceOfRecordUri(subjectUri)
  let exists: boolean
  if (space) {
    const req = { uri: subjectUri, allowedSpaceUris: [space] }
    exists = !!(await dataplane.getCommunityPost(req)).post
  } else if (new AtUri(subjectUri).collection === COMMUNITY_POST_COLLECTION) {
    exists = !!(await dataplane.getCommunityPost({ uri: subjectUri })).post
  } else {
    const { records } = await dataplane.getPostRecords({ uris: [subjectUri] })
    exists = !!records[0]?.cid
  }
  if (!exists) {
    throw new InvalidRequestError('Subject post not found', 'InvalidSubject')
  }
}
