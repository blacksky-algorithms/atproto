import { AtUri, isPublicAtUriString } from '@atproto/syntax'
import {
  AuthRequiredError,
  InvalidRequestError,
  type Server,
  UpstreamFailureError,
} from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { community } from '../../../../lexicons/index.js'
import {
  isSpaceRecordUri,
  spaceOfRecordUri,
  spaceRecordAuthor,
} from '../space-uri.js'
import { canContributeToSpace, canViewCommunityPost } from '../tenant-gate.js'

const PROJECTOR_ISSUERS = () =>
  new Set(
    (process.env.SPACE_PROJECTOR_ISSUERS ?? '')
      .split(',')
      .map((did) => did.trim())
      .filter(Boolean),
  )

const LEGACY_POST_COLLECTION = 'community.blacksky.feed.post'

// A space post may reply to or quote a legacy stub post, whose author is the
// at-uri host rather than a segment of a space URI.
const recordAuthor = (uri: unknown): string | null => {
  if (isSpaceRecordUri(uri)) return spaceRecordAuthor(uri)
  if (!isPublicAtUriString(uri)) return null
  const parsed = new AtUri(uri)
  return parsed.collection === LEGACY_POST_COLLECTION ? parsed.host : null
}

const notificationCandidates = (
  collection: string,
  record: Record<string, any>,
) => {
  const dids = new Set<string>()
  if (collection === 'app.bsky.feed.repost') {
    const subjectAuthor = recordAuthor(record.subject?.uri)
    if (subjectAuthor) dids.add(subjectAuthor)
    return dids
  }
  const parentAuthor = recordAuthor(record.reply?.parent?.uri)
  if (parentAuthor) dids.add(parentAuthor)
  for (const facet of Array.isArray(record.facets) ? record.facets : []) {
    for (const feature of Array.isArray(facet?.features)
      ? facet.features
      : []) {
      if (
        feature?.$type === 'app.bsky.richtext.facet#mention' &&
        typeof feature.did === 'string'
      ) {
        dids.add(feature.did)
      }
    }
  }
  const quoted =
    record.embed?.$type === 'app.bsky.embed.record'
      ? record.embed.record?.uri
      : record.embed?.$type === 'app.bsky.embed.recordWithMedia'
        ? record.embed.record?.record?.uri
        : undefined
  const quotedAuthor = recordAuthor(quoted)
  if (quotedAuthor) dids.add(quotedAuthor)
  return dids
}

type ProjectionOp =
  community.blacksky.space.projectRecords.$InputBody['ops'][number]

const admitOp = async (ctx: AppContext, op: ProjectionOp) => {
  const record = isSpaceRecordUri(op.uri) ? new AtUri(op.uri) : null
  if (
    !record ||
    spaceOfRecordUri(op.uri) !== op.space ||
    record.authorDid !== op.author ||
    record.collection !== op.collection
  ) {
    throw new InvalidRequestError(
      'projection does not name a record in its asserted space',
      'InvalidProjection',
    )
  }
  // A removed member keeps the right to delete their own posts.
  if (
    op.collection === 'app.bsky.feed.post' &&
    op.operation !== 'delete' &&
    !(await canContributeToSpace(ctx, op.space, op.author))
  ) {
    throw new AuthRequiredError(
      'author is not admitted to this space',
      'NotAuthorized',
    )
  }
  const projected = op.record
  return {
    spaceUri: op.space,
    author: op.author,
    uri: op.uri,
    cid: op.cid ?? '',
    revision: op.revision,
    operation: op.operation,
    collection: op.collection,
    recordJson: projected ? JSON.stringify(projected) : '',
    actionUri: op.actionUri ?? '',
    allowedNotificationDids:
      op.operation === 'create' && projected
        ? await allowedNotificationDids(ctx, op, projected)
        : [],
  }
}

const allowedNotificationDids = async (
  ctx: AppContext,
  op: ProjectionOp,
  projected: Record<string, any>,
) => {
  const candidates = notificationCandidates(op.collection, projected)
  candidates.delete(op.author)
  const allowed: string[] = []
  for (const did of candidates) {
    let canView: boolean
    try {
      canView = await canViewCommunityPost(
        ctx,
        { uri: op.uri, spaceUri: op.space },
        did,
        { retryUnavailable: true },
      )
    } catch (err) {
      throw new UpstreamFailureError(
        'notification gate unavailable',
        'UpstreamFailure',
        { cause: err },
      )
    }
    if (canView) allowed.push(did)
  }
  return allowed
}

type ProjectRecordsContext = {
  input: { body: community.blacksky.space.projectRecords.$InputBody }
  auth: { credentials: { iss: string } }
}

export const projectRecordsHandler =
  (ctx: AppContext) =>
  async ({ input, auth }: ProjectRecordsContext) => {
    const issuer = auth.credentials.iss
    if (!PROJECTOR_ISSUERS().has(issuer)) {
      throw new AuthRequiredError(
        'untrusted projection issuer',
        'UntrustedIssuer',
      )
    }

    const ops: Awaited<ReturnType<typeof admitOp>>[] = []
    for (const op of input.body.ops) {
      ops.push(await admitOp(ctx, op))
    }
    const { rejected } = await ctx.dataplane.projectCommunityRecords({ ops })
    if (rejected) {
      throw new InvalidRequestError(rejected, 'InvalidProjection')
    }
    return { encoding: 'application/json' as const, body: {} }
  }

export default function (server: Server, ctx: AppContext) {
  const handler = projectRecordsHandler(ctx)
  server.add(community.blacksky.space.projectRecords, {
    auth: ctx.authVerifier.standard,
    handler: ({ input, auth }) => handler({ input, auth }),
  })
}
