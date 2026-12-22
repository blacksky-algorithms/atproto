import { dedupeStrs } from '@atproto/common'
import type { UriString } from '@atproto/lex-schema'
import { SPACE_URI_PREFIX } from '@atproto/syntax'
import type { DataPlaneClient } from '../data-plane/client/index.js'
import { com } from '../lexicons/index.js'
import type { AudienceRecord } from '../proto/bsky_pb.js'
import type { ParsedLabelers } from '../util.js'
import { type Label, Labels, NEEDS_REVIEW_LABEL } from './label.js'
import { HydrationMap, parseJsonBytes } from './util.js'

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
    /** Whose labels the viewer takes, besides those of each space's owner. */
    private labelers: ParsedLabelers = { dids: [], redact: new Set() },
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
      labelers: [...this.labelers.dids],
    })
    need.forEach((uri, i) => {
      const found = res.records.at(i)
      this.records.set(uri, found?.record?.cid ? found : undefined)
    })
  }

  get(uri: string): AudienceRecord | undefined {
    return this.records.get(uri)
  }

  /** The labels on what was loaded of `uris`, kept as public ones are. */
  labels(uris: string[]): Labels {
    const map = new Labels()
    for (const uri of uris) {
      const labels = new HydrationMap<`${string}::${string}`, Label>()
      let needsReview = false
      for (const bytes of this.records.get(uri)?.labels ?? []) {
        const label = parseJsonBytes(com.atproto.label.defs.label, bytes)
        if (!label) continue
        // Acted on here and kept from the client, as for a public post.
        if (
          label.val === NEEDS_REVIEW_LABEL &&
          this.labelers.redact.has(label.src)
        ) {
          needsReview = true
        } else {
          labels.set(Labels.key(label), label)
        }
      }
      if (!labels.size && !needsReview) continue
      map.set(uri as UriString, {
        isImpersonation: false,
        isTakendown: false,
        needsReview,
        labels,
      })
    }
    return map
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
