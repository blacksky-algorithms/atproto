import { SPACE_URI_PREFIX, isAtUriString } from '@atproto/syntax'
import {
  parseSpaceRecordUri,
  spaceUriOf,
} from '../../../community/blacksky/space-uri.js'

export type NotificationDomain =
  | { type: 'public' }
  | { type: 'space'; spaceUri: string }
  | { type: 'audience' }
  | { type: 'invalid' }

const uriDomain = (uri: string | null | undefined): NotificationDomain => {
  if (!uri) return { type: 'invalid' }
  if (uri.startsWith(SPACE_URI_PREFIX)) return { type: 'audience' }
  const space = parseSpaceRecordUri(uri)
  if (space) return { type: 'space', spaceUri: spaceUriOf(space) }
  const parts = uri.startsWith('at://') ? uri.slice(5).split('/') : []
  if (parts[1] === 'space') return { type: 'invalid' }
  return isAtUriString(uri) ? { type: 'public' } : { type: 'invalid' }
}

export function classifyNotificationDomain(notification: {
  uri: string
  reasonSubject?: string
}): NotificationDomain {
  const record = uriDomain(notification.uri)
  if (record.type === 'invalid') return record
  if (!notification.reasonSubject) return record

  const subject = uriDomain(notification.reasonSubject)
  // What is written in an audience space may be about what is public, as a
  // quote is. Nothing else crosses from one kind to another.
  if (record.type === 'audience' && subject.type === 'public') return record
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
