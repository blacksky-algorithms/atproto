import { isPublicAtUriString } from '@atproto/syntax'
import { spaceOfRecordUri } from '../../../community/blacksky/space-uri.js'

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
