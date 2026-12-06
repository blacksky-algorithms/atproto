import { subsystemLogger } from '@atproto/common'
import type { AtUriString, CidString } from '@atproto/lex-schema'
import { isSpaceAtUriString } from '@atproto/syntax'
import {
  AuthRequiredError,
  InvalidRequestError,
  type Server,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import {
  getServiceEndpoint,
  unpackIdentityServices,
} from '../../../../data-plane/client/util.js'
import { community } from '../../../../lexicons/index.js'
import { findBlobMetadata } from '../../../../util/find-blob-refs.js'

const logger = subsystemLogger('bsky:moderation')

const COMMUNITY_POST_COLLECTION = 'community.blacksky.feed.post'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.feed.submitPost, {
    auth: ctx.authVerifier.standard,
    handler: async ({ input, auth, req }) => {
      const requesterDid = auth.credentials.iss

      const features = ctx.featureGatesClient.scope(
        ctx.featureGatesClient.parseUserContextFromHandler({
          viewer: requesterDid,
          req,
        }),
      )
      if (features.checkGate(features.Gate.BlackskyOnlyMigration)) {
        throw new InvalidRequestError(
          'Please update the Blacksky app to continue posting Blacksky Only.',
          'UpdateRequired',
        )
      }

      const { isMember } = await ctx.dataplane.checkCommunityMembership({
        did: requesterDid,
      })

      if (!isMember) {
        throw new AuthRequiredError(
          'Must be a Blacksky community member',
          'MembershipRequired',
        )
      }

      const {
        rkey,
        text,
        facets,
        reply,
        embed,
        langs,
        labels,
        tags,
        createdAt,
        expectedCid,
      } = input.body

      // Validate reply cascade
      if (reply) {
        const rootUri = reply.root.uri
        // This endpoint only ever writes a stub post, which has no space. A
        // reply into a space thread has to be written into that space, or the
        // thread ends up spanning two access domains.
        if (
          isSpaceAtUriString(rootUri) ||
          isSpaceAtUriString(reply.parent.uri)
        ) {
          throw new InvalidRequestError(
            'Replies to space posts must be written into the space',
            'InvalidReply',
          )
        }
        if (!rootUri.includes(COMMUNITY_POST_COLLECTION)) {
          throw new InvalidRequestError(
            'Replies to community posts must reference community posts',
            'InvalidReply',
          )
        }
        const { exists } = await ctx.dataplane.communityPostExists({
          uri: rootUri,
        })
        if (!exists) {
          throw new InvalidRequestError(
            'Reply root post not found',
            'InvalidReply',
          )
        }
      }

      // Same reasoning as the reply guard: a quote of a space record inside a
      // post that every community member can read discloses that the record
      // exists, and who wrote it.
      const quotedUri =
        (embed as any)?.record?.uri ?? (embed as any)?.record?.record?.uri
      if (isSpaceAtUriString(quotedUri)) {
        throw new InvalidRequestError(
          'Cannot quote a space post outside its space',
          'InvalidEmbed',
        )
      }

      const uri =
        `at://${requesterDid}/${COMMUNITY_POST_COLLECTION}/${rkey}` as AtUriString

      const { threadgateAllow, embeddingRules } = input.body as {
        threadgateAllow?: unknown[]
        embeddingRules?: unknown[]
      }
      const { cid, cidVerified, rejected } =
        await ctx.dataplane.submitCommunityPost({
          uri,
          rkey,
          creator: requesterDid,
          text,
          facets: facets ? JSON.stringify(facets) : '',
          replyRoot: reply?.root.uri ?? '',
          replyRootCid: reply?.root.cid ?? '',
          replyParent: reply?.parent.uri ?? '',
          replyParentCid: reply?.parent.cid ?? '',
          embed: embed ? JSON.stringify(embed) : '',
          langs: langs?.join(',') ?? '',
          labels: labels ? JSON.stringify(labels) : '',
          tags: tags?.join(',') ?? '',
          createdAt,
          expectedCid: expectedCid ?? '',
          threadgateAllow:
            reply == null && threadgateAllow
              ? JSON.stringify(threadgateAllow)
              : '',
          embeddingRules: embeddingRules ? JSON.stringify(embeddingRules) : '',
        })
      if (rejected === 'InvalidCreatedAt') {
        throw new InvalidRequestError(
          'createdAt must be a canonical ISO-8601 timestamp',
        )
      }
      if (rejected === 'BlockedFromReply') {
        throw new InvalidRequestError(
          'Cannot reply to this thread',
          'BlockedActor',
        )
      }
      if (rejected === 'ReplyNotAllowed') {
        throw new InvalidRequestError(
          'The thread author has limited who can reply',
          'ReplyNotAllowed',
        )
      }
      if (rejected === 'EmbeddingDisabled') {
        throw new InvalidRequestError(
          'The quoted post has quotes disabled',
          'EmbeddingDisabled',
        )
      }
      // If client provided expectedCid but it didn't match, reject
      if (expectedCid && !cidVerified) {
        throw new InvalidRequestError(
          `CID mismatch: expected ${expectedCid}, computed ${cid}`,
          'CidMismatch',
        )
      }

      // Enqueue for moderation (fire-and-forget with internal retry)
      if (ctx.moderationClient) {
        let pdsEndpoint: string | undefined
        try {
          const identity = await ctx.dataplane.getIdentityByDid({
            did: requesterDid,
          })
          const services = unpackIdentityServices(identity.services)
          pdsEndpoint = getServiceEndpoint(services, {
            id: 'atproto_pds',
            type: 'AtprotoPersonalDataServer',
          })
        } catch (err) {
          logger.warn(
            { err, did: requesterDid },
            'failed to resolve PDS endpoint for moderation enqueue',
          )
        }

        if (pdsEndpoint) {
          const blobs = embed ? findBlobMetadata(embed) : []
          const blobCids = blobs.map((blob) => blob.cid)
          ctx.moderationClient
            .enqueue({
              did: requesterDid,
              collection: COMMUNITY_POST_COLLECTION,
              rkey,
              pdsEndpoint,
              blobCids: blobCids.length > 0 ? blobCids : undefined,
              blobs: blobs.length > 0 ? blobs : undefined,
            })
            .catch(() => {}) // error already logged inside client
        }
      }

      return {
        encoding: 'application/json' as const,
        body: { uri: uri as AtUriString, cid: cid as CidString },
      }
    },
  })
}
