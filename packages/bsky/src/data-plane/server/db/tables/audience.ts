import type { Generated } from 'kysely'

export const spaceTableName = 'audience_space'
export const writerTableName = 'audience_writer'
export const appRequestTableName = 'audience_app_request'
export const detachedQuoteTableName = 'detached_quote'
export const leftTableName = 'audience_left'

export interface AudienceSpace {
  uri: string
  did: string
  audience: string
  managingApp: string
  active: Generated<boolean>
  createdAt: string
  updatedAt: string
}

export interface AudienceWriter {
  spaceUri: string
  did: string
  createdAt: string
}

export interface AudienceAppRequest {
  spaceUri: string
  clientId: string
  allowed: boolean
  allowedAt: string | null
  firstAskedAt: string
  lastAskedAt: string
}

export interface DetachedQuote {
  postUri: string
  quoteUri: string
  did: string
  createdAt: string
}

export interface AudienceLeft {
  ownerDid: string
  did: string
  createdAt: string
}

export type PartialDB = {
  [spaceTableName]: AudienceSpace
  [writerTableName]: AudienceWriter
  [appRequestTableName]: AudienceAppRequest
  [detachedQuoteTableName]: DetachedQuote
  [leftTableName]: AudienceLeft
}
