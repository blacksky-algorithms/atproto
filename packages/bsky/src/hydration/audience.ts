import { dedupeStrs } from '@atproto/common'
import { SPACE_URI_PREFIX } from '@atproto/syntax'
import type { DataPlaneClient } from '../data-plane/client/index.js'
import type { AudienceRecord } from '../proto/bsky_pb.js'

export const isSpaceUri = (uri: string) => uri.startsWith(SPACE_URI_PREFIX)

/**
 * What one viewer may see in audience spaces, for the length of a request.
 * Nothing in a space reaches hydration except through here.
 */
export class AudienceReads {
  private records = new Map<string, AudienceRecord | undefined>()

  constructor(
    private dataplane: DataPlaneClient,
    readonly viewer: string,
    /** Also opens, as a limited view, a post that quotes one of theirs. */
    private quoting: boolean,
    /** Opens whatever is held, for the moderation service. */
    readonly moderator = false,
  ) {}

  async load(uris: string[]): Promise<void> {
    const need = dedupeStrs(
      uris.filter((uri) => isSpaceUri(uri) && !this.records.has(uri)),
    )
    if (!need.length) return
    const res = await this.dataplane.getAudienceRecords({
      uris: need,
      viewerDid: this.viewer,
      includeQuoting: this.quoting,
      moderator: this.moderator,
    })
    need.forEach((uri, i) => {
      const found = res.records.at(i)
      this.records.set(uri, found?.record?.cid ? found : undefined)
    })
  }

  get(uri: string): AudienceRecord | undefined {
    return this.records.get(uri)
  }
}

/** The likes or reposts of a post, newest first, as far as `audience` may see. */
export const engagementUris = (
  dataplane: DataPlaneClient,
  kind: 'likes' | 'reposts',
  req: {
    subject: { uri: string; cid?: string }
    cursor?: string
    limit?: number
  },
  audience?: AudienceReads,
) => {
  if (isSpaceUri(req.subject.uri)) {
    return dataplane.getAudienceEngagement({
      subjectUri: req.subject.uri,
      viewerDid: audience?.viewer,
      reposts: kind === 'reposts',
      cursor: req.cursor,
      limit: req.limit,
    })
  }
  return kind === 'likes'
    ? dataplane.getLikesBySubjectSorted(req)
    : dataplane.getRepostsBySubject(req)
}
