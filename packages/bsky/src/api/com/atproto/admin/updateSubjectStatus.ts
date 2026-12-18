import { Timestamp } from '@bufbuild/protobuf'
import { SPACE_URI_PREFIX } from '@atproto/syntax'
import {
  AuthRequiredError,
  InvalidRequestError,
  type Server,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { com, community } from '../../../../lexicons/index.js'
import {
  namesAudienceRecord,
  parseAudienceSpace,
} from '../../../community/blacksky/audience/space.js'

const spaceRef = community.blacksky.audience.defs.spaceRef

// A whole audience space, null when it is named badly, or not a space at all.
const audienceSpace = (subject: Record<string, unknown>) => {
  if (!spaceRef.$isTypeOf(subject)) return undefined
  return spaceRef.$matches(subject) ? parseAudienceSpace(subject.space) : null
}

export default function (server: Server, ctx: AppContext) {
  server.add(com.atproto.admin.updateSubjectStatus, {
    auth: ctx.authVerifier.roleOrModService,
    handler: async ({ input, auth }) => {
      const { canPerformTakedown } = ctx.authVerifier.parseCreds(auth)
      if (!canPerformTakedown) {
        throw new AuthRequiredError(
          'Must be a full moderator to update subject state',
        )
      }
      const now = new Date()
      const { subject, takedown } = input.body
      if (takedown) {
        const space = audienceSpace(subject)
        if (com.atproto.admin.defs.repoRef.$isTypeOf(subject)) {
          if (takedown.applied) {
            await ctx.dataplane.takedownActor({
              did: subject.did,
              ref: takedown.ref,
              seen: Timestamp.fromDate(now),
            })
          } else {
            await ctx.dataplane.untakedownActor({
              did: subject.did,
              seen: Timestamp.fromDate(now),
            })
          }
        } else if (com.atproto.repo.strongRef.$isTypeOf(subject)) {
          // A whole space is named as one, not as a record.
          if (
            subject.uri.startsWith(SPACE_URI_PREFIX) &&
            !namesAudienceRecord(subject.uri)
          ) {
            throw new InvalidRequestError('Not a record in an audience space')
          }
          if (takedown.applied) {
            await ctx.dataplane.takedownRecord({
              recordUri: subject.uri,
              ref: takedown.ref,
              seen: Timestamp.fromDate(now),
            })
          } else {
            await ctx.dataplane.untakedownRecord({
              recordUri: subject.uri,
              seen: Timestamp.fromDate(now),
            })
          }
        } else if (space !== undefined) {
          if (!space) {
            throw new InvalidRequestError('Not an audience space')
          }
          if (takedown.applied) {
            await ctx.dataplane.takedownRecord({
              recordUri: space.uri,
              ref: takedown.ref,
              seen: Timestamp.fromDate(now),
            })
          } else {
            await ctx.dataplane.untakedownRecord({
              recordUri: space.uri,
              seen: Timestamp.fromDate(now),
            })
          }
        } else if (com.atproto.admin.defs.repoBlobRef.$isTypeOf(subject)) {
          if (takedown.applied) {
            await ctx.dataplane.takedownBlob({
              did: subject.did,
              cid: subject.cid,
              ref: takedown.ref,
              seen: Timestamp.fromDate(now),
            })
          } else {
            await ctx.dataplane.untakedownBlob({
              did: subject.did,
              cid: subject.cid,
              seen: Timestamp.fromDate(now),
            })
          }
        } else {
          throw new InvalidRequestError(
            `Invalid subject type: ${subject.$type}`,
          )
        }
      }

      return {
        encoding: 'application/json',
        body: {
          subject,
          takedown,
        },
      }
    },
  })
}
