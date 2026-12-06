import {
  AuthRequiredError,
  InvalidRequestError,
  type Server,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import {
  isSpaceRecordUri,
  spaceOfRecordUri,
  spaceRecordAuthor,
} from '../space-uri.js'
import { canViewCommunityPost } from '../tenant-gate.js'
import { fileSpaceReport } from './acorn-auth.js'

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.moderation.createSpaceReport, {
    auth: ctx.authVerifier.standard,
    handler: async ({ input, auth }) => {
      const reporterDid = auth.credentials.iss
      const { subject, reasonType, reason } = input.body
      const spaceUri = spaceOfRecordUri(subject.uri)
      const authorDid = spaceRecordAuthor(subject.uri)
      if (!isSpaceRecordUri(subject.uri) || !spaceUri || !authorDid) {
        throw new InvalidRequestError(
          'Subject must be an at:space/ record',
          'InvalidSubject',
        )
      }

      const post = { uri: subject.uri, spaceUri }
      const canView = await canViewCommunityPost(ctx, post, reporterDid, {
        retryUnavailable: true,
      })
      if (!canView) {
        throw new AuthRequiredError('Caller cannot read this space')
      }

      const res = await ctx.dataplane.getCommunityPost({
        uri: subject.uri,
        allowedSpaceUris: [spaceUri],
      })
      if (!res.post) {
        throw new InvalidRequestError('Post not found', 'PostNotFound')
      }
      const subjectCid = subject.cid ?? res.post.cid

      // Never Ozone: a private space URI must not reach a public label or
      // report stream (0016 §13.9).
      const { id, createdAt } = await fileSpaceReport({
        subjectUri: subject.uri,
        subjectCid,
        authorDid,
        reporterDid,
        reasonType,
        reason,
      })

      return {
        encoding: 'application/json' as const,
        body: {
          id,
          reasonType,
          reason,
          subject: { uri: subject.uri, cid: subjectCid },
          reportedBy: reporterDid,
          createdAt,
        },
      }
    },
  })
}
