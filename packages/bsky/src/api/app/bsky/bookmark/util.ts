import { AtUri } from '@atproto/syntax'
import { InvalidRequestError } from '@atproto/xrpc-server'
import { app } from '../../../../lexicons/index.js'
import { isSpaceRecordUri } from '../../../community/blacksky/space-uri.js'

// Bookmarks live in a public stash, so a private space post never goes in it.
export const validateUri = (uri: string) => {
  const atUri = new AtUri(uri)
  if (isSpaceRecordUri(uri) || atUri.collection !== app.bsky.feed.post.$type) {
    throw new InvalidRequestError(
      `Only '${app.bsky.feed.post.$type}' records can be bookmarked`,
      'UnsupportedCollection',
    )
  }
}
