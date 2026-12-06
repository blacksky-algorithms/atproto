import type { SpaceAtUriString } from '@atproto/syntax'
import {
  AuthRequiredError,
  InvalidRequestError,
  type Server,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import {
  PeerModNotConfiguredError,
  emitAcknowledgeEvent,
  emitLabelEvent,
  emitReportEvent,
  hasPeerModBadge,
} from '../../../../peer-mod.js'
import { isSpaceRecordUri } from '../space-uri.js'
import { writeSpaceLabel } from './acorn-auth.js'
import { assertLabelSubjectExists } from './label-subject.js'

// Space labels never go to Ozone: its label stream is public (0016 §13.9).
const applySpaceLabel = async (
  ctx: AppContext,
  callerDid: string,
  label: {
    subjectUri: SpaceAtUriString
    subjectCid: string
    val: string
    reason?: string
  },
) => {
  const rkey = await writeSpaceLabel({ ...label, actorDid: callerDid })
  await ctx.dataplane.recordPeerModLabel({
    subjectUri: label.subjectUri,
    subjectCid: label.subjectCid,
    val: label.val,
    peerModDid: callerDid,
    ozoneEventId: rkey,
  })
  return {
    encoding: 'application/json' as const,
    body: { val: label.val, subjectUri: label.subjectUri },
  }
}

export default function (server: Server, ctx: AppContext) {
  server.add(community.blacksky.moderation.applyLabel, {
    auth: ctx.authVerifier.standard,
    handler: async ({ input, auth }) => {
      const callerDid = auth.credentials.iss
      if (!(await hasPeerModBadge(ctx.dataplane, callerDid))) {
        throw new AuthRequiredError(
          'Caller is not a peer-moderator',
          'PeerModRequired',
        )
      }

      const { subjectUri, subjectCid, val, reason } = input.body
      await assertLabelSubjectExists(ctx.dataplane, subjectUri)

      if (isSpaceRecordUri(subjectUri)) {
        return applySpaceLabel(ctx, callerDid, {
          subjectUri,
          subjectCid,
          val,
          reason,
        })
      }

      // Ozone first, DB second — a failed Ozone call leaves no orphan row.
      let ozoneEventId = ''
      try {
        const ev = await emitLabelEvent(ctx.peerModConfig, {
          subjectUri,
          subjectCid,
          val,
          peerModDid: callerDid,
          comment: reason,
          negate: false,
        })
        ozoneEventId = ev.id
      } catch (err) {
        if (err instanceof PeerModNotConfiguredError) {
          throw new InvalidRequestError(
            'Peer-mod is not configured on this appview',
            'OzoneFailed',
          )
        }
        throw new InvalidRequestError(
          `Ozone emitEvent failed: ${(err as Error).message}`,
          'OzoneFailed',
        )
      }

      await ctx.dataplane.recordPeerModLabel({
        subjectUri,
        subjectCid,
        val,
        peerModDid: callerDid,
        ozoneEventId,
      })

      const auditComment = reason
        ? `Peer-mod label "${val}" applied: ${reason}`
        : `Peer-mod label "${val}" applied`
      try {
        await emitReportEvent(ctx.peerModConfig, {
          subjectUri,
          subjectCid,
          peerModDid: callerDid,
          comment: auditComment,
        })
        await emitAcknowledgeEvent(ctx.peerModConfig, {
          subjectUri,
          subjectCid,
          peerModDid: callerDid,
          comment: auditComment,
        })
      } catch (err) {
        console.warn(
          '[applyLabel] audit-trail report/ack emit failed:',
          (err as Error).message,
        )
      }

      return {
        encoding: 'application/json' as const,
        body: { val, subjectUri },
      }
    },
  })
}
