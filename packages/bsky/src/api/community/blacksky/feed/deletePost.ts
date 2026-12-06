import { AtUri, SPACE_URI_PREFIX } from '@atproto/syntax'
import { InvalidRequestError, type Server } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import {
  blackskySpaceUri,
  isSpaceRecordUri,
  spaceOfRecordUri,
  spaceRecordAuthor,
} from '../space-uri.js'

const postAuthor = (uri: string): string | null => {
  if (isSpaceRecordUri(uri)) {
    const isBlackskyPost =
      new AtUri(uri).collection === 'app.bsky.feed.post' &&
      spaceOfRecordUri(uri) === blackskySpaceUri()
    return isBlackskyPost ? spaceRecordAuthor(uri) : null
  }
  if (uri.startsWith(SPACE_URI_PREFIX)) return null
  const legacy = new AtUri(uri)
  return legacy.collection === 'community.blacksky.feed.post'
    ? legacy.host
    : null
}

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.feed.deletePost, {
    auth: ctx.authVerifier.standard,
    handler: async ({ input, auth }) => {
      const requesterDid = auth.credentials.iss
      // Ownership, not membership: a removed member can still delete their
      // own posts.
      const { uri } = input.body
      const { deleted } =
        postAuthor(uri) === requesterDid
          ? await ctx.dataplane.deleteCommunityPost({ uri, requesterDid })
          : { deleted: false }
      if (!deleted) {
        throw new InvalidRequestError(
          'Post not found or not owned by requester',
          'PostNotFound',
        )
      }

      return {
        encoding: 'application/json' as const,
        body: {},
      }
    },
  })
}
