import type { GeneratedAlways } from 'kysely'

export const recordTableName = 'space_record'
export const postTableName = 'space_post'
export const likeTableName = 'space_like'
export const repostTableName = 'space_repost'
export const labelTableName = 'space_label'
export const takedownTableName = 'space_takedown'
export const closeFriendTableName = 'space_close_friend'

export interface SpaceRecord {
  uri: string
  cid: string
  spaceUri: string
  did: string
  collection: string
  rkey: string
  rev: string
  json: string
  source: string
  indexedAt: string
}

export interface SpacePost {
  uri: string
  cid: string
  spaceUri: string
  creator: string
  replyRoot: string | null
  replyRootCid: string | null
  replyParent: string | null
  replyParentCid: string | null
  quoteUri: string | null
  quoteCid: string | null
  invalidReplyRoot: boolean | null
  violatesThreadGate: boolean | null
  violatesEmbeddingRules: boolean | null
  hasThreadGate: boolean | null
  hasPostGate: boolean | null
  createdAt: string
  indexedAt: string
  sortAt: GeneratedAlways<string>
}

export interface SpaceEngagement {
  uri: string
  cid: string
  spaceUri: string
  creator: string
  subject: string
  subjectCid: string
  createdAt: string
  indexedAt: string
  sortAt: GeneratedAlways<string>
}

export interface SpaceLabel {
  uri: string
  spaceUri: string
  src: string
  subject: string
  subjectCid: string | null
  val: string
  cts: string
  exp: string | null
  indexedAt: string
}

export interface SpaceTakedown {
  uri: string
  takedownRef: string
  createdAt: string
}

export interface SpaceCloseFriend {
  uri: string
  spaceUri: string
  creator: string
  subjectDid: string
  followUri: string
  followedByUri: string
  createdAt: string
  indexedAt: string
}

export type PartialDB = {
  [recordTableName]: SpaceRecord
  [postTableName]: SpacePost
  [likeTableName]: SpaceEngagement
  [repostTableName]: SpaceEngagement
  [labelTableName]: SpaceLabel
  [takedownTableName]: SpaceTakedown
  [closeFriendTableName]: SpaceCloseFriend
}
