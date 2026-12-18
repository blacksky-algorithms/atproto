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
  ) {}

  async load(uris: string[]): Promise<void> {
    const need = dedupeStrs(
      uris.filter((uri) => isSpaceUri(uri) && !this.records.has(uri)),
    )
    if (!need.length) return
    const res = await this.dataplane.getAudienceRecords({
      uris: need,
      viewerDid: this.viewer,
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
