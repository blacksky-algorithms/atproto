import { AtUri, isPublicAtUriString } from '@atproto/syntax'
import {
  blackskySpaceUri,
  spaceOfRecordUri,
} from '../../../community/blacksky/space-uri.js'

const LEGACY_POST_COLLECTION = 'community.blacksky.feed.post'

// A Blacksky space post can reply to or quote a legacy community post; the
// notification is still the space's, gated by the space.
const isLegacyPost = (uri: string) =>
  isPublicAtUriString(uri) &&
  new AtUri(uri).collection === LEGACY_POST_COLLECTION

export type NotificationDomain =
  { type: 'public' } | { type: 'space'; spaceUri: string } | { type: 'invalid' }

const uriDomain = (
  uri: string | null | undefined,
):
  | { type: 'public' }
  | { type: 'space'; spaceUri: string }
  | { type: 'invalid' } => {
  const spaceUri = spaceOfRecordUri(uri)
  if (spaceUri) return { type: 'space', spaceUri }
  return isPublicAtUriString(uri) ? { type: 'public' } : { type: 'invalid' }
}

export function classifyNotificationDomain(notification: {
  uri: string
  reasonSubject?: string
}): NotificationDomain {
  const record = uriDomain(notification.uri)
  if (record.type === 'invalid') return record
  if (!notification.reasonSubject) return record

  if (
    record.type === 'space' &&
    record.spaceUri === blackskySpaceUri() &&
    isLegacyPost(notification.reasonSubject)
  ) {
    return record
  }
  const subject = uriDomain(notification.reasonSubject)
  if (subject.type === 'invalid' || subject.type !== record.type) {
    return { type: 'invalid' }
  }
  if (
    record.type === 'space' &&
    subject.type === 'space' &&
    record.spaceUri !== subject.spaceUri
  ) {
    return { type: 'invalid' }
  }
  return record
}
