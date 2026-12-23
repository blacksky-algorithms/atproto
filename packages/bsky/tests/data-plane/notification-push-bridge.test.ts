import { Code, ConnectError } from '@connectrpc/connect'
import type { Insertable } from 'kysely'
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from 'vitest'
import { lexStringify } from '@atproto/lex'
import { Database } from '../../src/data-plane/server/db/index.js'
import type { Notification } from '../../src/data-plane/server/db/tables/notification.js'
import {
  NotificationPushBridge,
  type NotificationPushBridgeConfig,
  type NotificationRow,
  getCourierNotificationId,
  shouldPushForReason,
  toCourierNotification,
} from '../../src/data-plane/server/notification-push-bridge.js'
import {
  GENERIC_PUSH_COPY,
  snippetUriForRow,
} from '../../src/data-plane/server/notification-push-copy.js'
import { Namespaces } from '../../src/stash.js'

const GATED_SPACE = 'at://did:plc:tenant/space/community.blacksky.feed/private'
const AUDIENCE =
  'at:space/did:plc:recipient/community.blacksky.audience/mutuals'
const AUDIENCE_POST = `${AUDIENCE}/did:plc:recipient/app.bsky.feed.post/root`
const AUDIENCE_REPLY = `${AUDIENCE}/did:plc:actor/app.bsky.feed.post/reply`
const AUDIENCE_WORDS = 'only for mutuals'

describe('notification push bridge', () => {
  let db: Database

  beforeAll(async () => {
    const url = process.env.DB_TEST_POSTGRES_URL || process.env.DB_POSTGRES_URL
    if (!url) {
      throw new Error('Missing DB_TEST_POSTGRES_URL or DB_POSTGRES_URL')
    }
    db = new Database({
      url,
      schema: 'bsky_notif_push_bridge',
    })
    await db.migrateToLatestOrThrow()
  })

  afterAll(async () => {
    await db.close()
  })

  afterEach(async () => {
    await db.db.deleteFrom('notification_push_outbox').execute()
    await db.db.deleteFrom('notification').execute()
    await db.db.deleteFrom('private_data').execute()
    await db.db.deleteFrom('post').execute()
    await db.db.deleteFrom('repost').execute()
    await db.db.deleteFrom('community_post').execute()
    await db.db.deleteFrom('space_takedown').execute()
    await db.db.deleteFrom('space_post').execute()
    await db.db.deleteFrom('space_record').execute()
    await db.db.deleteFrom('audience_space').execute()
    await db.db.deleteFrom('profile').execute()
    await db.db.deleteFrom('actor_block').execute()
    await db.db.deleteFrom('mute').execute()
    await db.db.deleteFrom('thread_mute').execute()
    await db.db.deleteFrom('follow').execute()
    await db.db.deleteFrom('actor').execute()
  })

  it('maps notification rows to deterministic courier payloads', () => {
    const row = notificationRow()
    const copy = { title: 'Alice', message: 'liked your post: hello world' }
    const notif = toCourierNotification(row, copy)

    expect(notif.id).toBe(getCourierNotificationId(row))
    expect(notif.recipientDid).toBe(row.did)
    expect(notif.title).toBe('Alice')
    expect(notif.message).toBe('liked your post: hello world')
    expect(notif).not.toHaveProperty('collapseKey')
    expect(notif.additional.toJson()).toEqual({
      reason: row.reason,
      uri: row.recordUri,
      cid: row.recordCid,
      subject: row.reasonSubject,
      recipientDid: row.did,
      actorDid: row.author,
    })

    const fallback = toCourierNotification(row)
    expect(fallback.title).toBe(GENERIC_PUSH_COPY.title)
    expect(fallback.message).toBe(GENERIC_PUSH_COPY.message)
  })

  it('applies reason-level push preferences', () => {
    expect(shouldPushForReason(undefined, 'like')).toBe(true)
    expect(
      shouldPushForReason(
        { like: { include: 'all', list: true, push: false } },
        'like',
      ),
    ).toBe(false)
    expect(
      shouldPushForReason(
        { reply: { include: 'all', list: true, push: true } },
        'reply',
      ),
    ).toBe(true)
    expect(shouldPushForReason(undefined, 'badge-granted')).toBe(false)
    expect(shouldPushForReason({}, 'close-friend-added')).toBe(true)
  })

  it('sends eligible notifications to courier without writing outbox on success', async () => {
    await insertCopyFixtures()
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    expect(req.notifications[0].id).toBe(getCourierNotificationId(row))
    expect(req.notifications[0].recipientDid).toBe(row.did)
    expect(req.notifications[0].title).toBe('Alice liked your post')
    expect(req.notifications[0].message).toBe('hello world')

    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('falls back to per-row copy defaults when author and post are unindexed', async () => {
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    expect(req.notifications[0].title).toBe('Someone liked your post')
    expect(req.notifications[0].message).toBe('')

    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('still delivers with generic copy when copy hydration fails', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    await insertCopyFixtures()
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)
    ;(bridge as any).hydratePushCopyContext = vi
      .fn()
      .mockRejectedValue(new Error('hydration db failure'))

    try {
      await bridge.flushOnceForTest([row.id])
    } finally {
      consoleError.mockRestore()
    }

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    expect(req.notifications[0].title).toBe(GENERIC_PUSH_COPY.title)
    expect(req.notifications[0].message).toBe(GENERIC_PUSH_COPY.message)

    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('writes outbox rows when courier handoff fails', async () => {
    const row = await insertNotification()
    const pushNotifications = vi
      .fn()
      .mockRejectedValue(new Error('courier down'))
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    const rows = await outboxRows()
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({
      notificationId: row.id,
      did: row.did,
      recordUri: row.recordUri,
      courierNotificationId: getCourierNotificationId(row),
      status: 'pending',
      attempts: 0,
      lastError: 'courier down',
    })
    expect(rows[0].expiresAt.getTime()).toBeGreaterThan(Date.now())
  })

  it('does not call courier or write outbox when push preference is disabled', async () => {
    await insertPreferences('did:plc:recipient', {
      like: { include: 'all', list: true, push: false },
    })
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('treats malformed stored preferences as default preferences', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    await insertRawPreferences('did:plc:recipient', '{not-json')
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    try {
      await bridge.flushOnceForTest([row.id])
    } finally {
      consoleError.mockRestore()
    }

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications[0].id).toBe(getCourierNotificationId(row))
  })

  it('keeps notification ids buffered after pre-courier failures', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)
    const getPushPreferencesByDid = vi
      .fn()
      .mockRejectedValueOnce(new Error('pre-courier db failure'))
      .mockResolvedValueOnce(new Map())
    ;(bridge as any).getPushPreferencesByDid = getPushPreferencesByDid

    try {
      await bridge.flushOnceForTest([row.id])
      await bridge.stop()
    } finally {
      consoleError.mockRestore()
    }

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)

    await bridge.flushOnceForTest()

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    expect(getPushPreferencesByDid).toHaveBeenCalledTimes(2)
  })

  it('does not call courier or write outbox for unknown reasons', async () => {
    const row = await insertNotification({ reason: 'badge-granted' })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('does not write outbox rows when courier rejects the batch as invalid', async () => {
    const row = await insertNotification()
    const pushNotifications = vi
      .fn()
      .mockRejectedValue(
        new ConnectError('message is required', Code.InvalidArgument),
      )
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('deletes retry rows when courier rejects them as invalid', async () => {
    const row = await insertNotification()
    await insertOutbox(row)
    const pushNotifications = vi
      .fn()
      .mockRejectedValue(
        new ConnectError('message is required', Code.InvalidArgument),
      )
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('deletes retry rows after successful courier handoff', async () => {
    await insertCopyFixtures()
    const row = await insertNotification()
    await insertOutbox(row)
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    expect(req.notifications[0].title).toBe('Alice liked your post')
    expect(req.notifications[0].message).toBe('hello world')
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('backs off retry rows after failed courier handoff', async () => {
    const row = await insertNotification()
    await insertOutbox(row)
    const before = await outboxRows()
    const pushNotifications = vi.fn().mockRejectedValue(new Error('still down'))
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    const rows = await outboxRows()
    expect(rows[0].status).toBe('retryable')
    expect(rows[0].attempts).toBe(1)
    expect(rows[0].lastError).toBe('still down')
    expect(rows[0].nextAttemptAt.getTime()).toBeGreaterThanOrEqual(
      before[0].nextAttemptAt.getTime(),
    )
  })

  it('deletes retry rows that exhaust max attempts', async () => {
    const row = await insertNotification()
    await insertOutbox(row)
    const pushNotifications = vi.fn().mockRejectedValue(new Error('still down'))
    const bridge = createBridge(pushNotifications, { maxAttempts: 1 })

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('deletes expired retry rows without calling courier', async () => {
    const row = await insertNotification()
    await insertOutbox(row, { expiresAt: new Date(Date.now() - 1000) })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('retries stale processing rows', async () => {
    const row = await insertNotification()
    await insertOutbox(row, {
      status: 'processing',
      updatedAt: new Date(Date.now() - 10 * 60 * 1000),
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('does not retry fresh processing rows', async () => {
    const row = await insertNotification()
    await insertOutbox(row, {
      status: 'processing',
      updatedAt: new Date(),
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).not.toHaveBeenCalled()
    const rows = await outboxRows()
    expect(rows[0].status).toBe('processing')
  })

  it('deletes expired processing rows without calling courier', async () => {
    const row = await insertNotification()
    await insertOutbox(row, {
      status: 'processing',
      expiresAt: new Date(Date.now() - 1000),
      updatedAt: new Date(Date.now() - 10 * 60 * 1000),
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('batches notification flushes into one courier call', async () => {
    const row1 = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/1',
    })
    const row2 = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/2',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row1.id, row2.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(2)
  })

  it('upserts outbox rows idempotently after repeated handoff failures', async () => {
    const row = await insertNotification()
    const pushNotifications = vi
      .fn()
      .mockRejectedValueOnce(new Error('first failure'))
      .mockRejectedValueOnce(new Error('second failure'))
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])
    await bridge.flushOnceForTest([row.id])

    const rows = await outboxRows()
    expect(rows).toHaveLength(1)
    expect(rows[0].lastError).toBe('second failure')
    expect(rows[0].courierNotificationId).toBe(getCourierNotificationId(row))
  })

  function createBridge(
    pushNotifications: ReturnType<typeof vi.fn>,
    configOverrides: Partial<NotificationPushBridgeConfig> = {},
  ) {
    return new NotificationPushBridge(db, testConfig(configOverrides), {
      courierClient: { pushNotifications } as any,
    })
  }

  async function insertNotification(
    overrides: Partial<NotificationRow> = {},
  ): Promise<NotificationRow> {
    return db.db
      .insertInto('notification')
      .values({
        did: 'did:plc:recipient',
        author: 'did:plc:actor',
        recordUri: 'at://did:plc:actor/app.bsky.feed.like/abc',
        recordCid: 'bafyrecordcid',
        reason: 'like',
        reasonSubject: 'at://did:plc:recipient/app.bsky.feed.post/root',
        sortAt: new Date().toISOString(),
        ...overrides,
        // Tests exercise reasons the dataplane union does not know about.
      } as Insertable<Notification>)
      .returningAll()
      .executeTakeFirstOrThrow()
  }

  it('never puts text from a gated feed into push copy', async () => {
    await insertCopyFixtures()
    const subject = `${GATED_SPACE}/did:plc:recipient/app.bsky.feed.post/gated`
    const row = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/gated',
      reasonSubject: subject,
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    // The push still goes out, and still names the actor — only the private
    // text is withheld, so the copy degrades to the phrase-only form.
    expect(req.notifications[0].title).toBe('Alice liked your post')
    expect(req.notifications[0].message).not.toContain('private feed secret')
  })

  it('hydrates snippet text for likes of community-only posts', async () => {
    await insertCopyFixtures()
    const row = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/comm',
      reasonSubject: 'at://did:plc:recipient/community.blacksky.feed.post/comm',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    expect(req.notifications[0].title).toBe('Alice liked your post')
    expect(req.notifications[0].message).toBe('community only post')

    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('pushes a repost of a community-only post with its text', async () => {
    await insertCopyFixtures()
    const row = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.repost/comm',
      reason: 'repost',
      reasonSubject: 'at://did:plc:recipient/community.blacksky.feed.post/comm',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications[0].title).toBe('Alice reposted your post')
    expect(req.notifications[0].message).toBe('community only post')
  })

  it('suppresses a repost push once the community-only post is flagged', async () => {
    await insertCopyFixtures()
    await db.db
      .updateTable('community_post')
      .set({ moderation_flagged_at: new Date().toISOString() })
      .where(
        'uri',
        '=',
        'at://did:plc:recipient/community.blacksky.feed.post/comm',
      )
      .execute()
    const row = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.repost/comm',
      reason: 'repost',
      reasonSubject: 'at://did:plc:recipient/community.blacksky.feed.post/comm',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('suppresses a repost push once the community-only post is deleted', async () => {
    await insertCopyFixtures()
    const row = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.repost/gone',
      reason: 'repost',
      reasonSubject: 'at://did:plc:recipient/community.blacksky.feed.post/gone',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
  })

  it('suppresses a via-repost push when the reposted community-only post is flagged', async () => {
    await insertCopyFixtures()
    const now = new Date().toISOString()
    await db.db
      .insertInto('repost')
      .values({
        uri: 'at://did:plc:recipient/app.bsky.feed.repost/via',
        cid: 'bafyrepostcid',
        creator: 'did:plc:recipient',
        subject: 'at://did:plc:author/community.blacksky.feed.post/flagged',
        subjectCid: 'bafycommunitypostcid',
        createdAt: now,
        indexedAt: now,
      })
      .execute()
    await db.db
      .insertInto('community_post')
      .values({
        uri: 'at://did:plc:author/community.blacksky.feed.post/flagged',
        cid: 'bafycommunitypostcid',
        rkey: 'flagged',
        creator: 'did:plc:author',
        text: 'flagged community post',
        moderation_flagged_at: now,
        createdAt: now,
        indexedAt: now,
      })
      .execute()
    const row = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/via',
      reason: 'like-via-repost',
      reasonSubject: 'at://did:plc:recipient/app.bsky.feed.repost/via',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
  })

  it('pushes a repost of a community-only post when the reposter is only repost-muted', async () => {
    await insertCopyFixtures()
    await insertMute('did:plc:recipient', 'did:plc:actor', {
      onlyReposts: true,
    })
    const row = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.repost/comm',
      reason: 'repost',
      reasonSubject: 'at://did:plc:recipient/community.blacksky.feed.post/comm',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
  })

  it('hydrates regular and community post snippets in one mixed flush', async () => {
    await insertCopyFixtures()
    const regular = await insertNotification()
    const community = await insertNotification({
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/comm',
      reasonSubject: 'at://did:plc:recipient/community.blacksky.feed.post/comm',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([regular.id, community.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(2)
    // Row order within a batch is not guaranteed; compare as a sorted set.
    const messages = req.notifications
      .map((notif: { message: string }) => notif.message)
      .sort()
    expect(messages).toEqual(['community only post', 'hello world'])
  })

  it('degrades community pushes to phrase-only copy when the launch switch is off', async () => {
    vi.stubEnv('COMMUNITY_POSTS_ENABLED', 'false')
    try {
      await insertCopyFixtures()
      const row = await insertNotification({
        recordUri: 'at://did:plc:actor/app.bsky.feed.like/comm',
        reasonSubject:
          'at://did:plc:recipient/community.blacksky.feed.post/comm',
      })
      const pushNotifications = vi.fn().mockResolvedValue({})
      const bridge = createBridge(pushNotifications)

      await bridge.flushOnceForTest([row.id])

      expect(pushNotifications).toHaveBeenCalledTimes(1)
      const req = pushNotifications.mock.calls[0][0]
      expect(req.notifications).toHaveLength(1)
      // Switch off → no community snippet → title-only push (phrase in title).
      expect(req.notifications[0].title).toBe('Alice liked your post')
      expect(req.notifications[0].message).toBe('')
    } finally {
      vi.unstubAllEnvs()
    }
  })

  describe('what touches an audience space', () => {
    const reply = { recordUri: AUDIENCE_REPLY, reason: 'reply' } as const
    const about = { ...reply, reasonSubject: AUDIENCE_POST }
    const pushed = async (run: (bridge: NotificationPushBridge) => unknown) => {
      const pushNotifications = vi.fn().mockResolvedValue({})
      await run(createBridge(pushNotifications))
      return pushNotifications.mock.calls.flatMap(
        ([req]) => req.notifications as { recipientDid: string }[],
      )
    }
    const flushed = async (...rows: NotificationRow[]) =>
      pushed((bridge) => bridge.flushOnceForTest(rows.map((row) => row.id)))
    const takedown = (uri: string) =>
      db.db
        .insertInto('space_takedown')
        .values({ uri, takedownRef: 'TEST', createdAt: now() })
        .execute()
    const unfollow = () =>
      db.db
        .deleteFrom('follow')
        .where('creator', '=', 'did:plc:actor')
        .execute()

    beforeEach(async () => {
      vi.stubEnv('BSKY_AUDIENCE_ENABLED', 'true')
      vi.stubEnv('MOD_SERVICE_DID', 'did:example:moderation')
      await insertAudienceFixtures()
    })

    afterEach(() => {
      vi.unstubAllEnvs()
    })

    it('is announced to one who may open it, without its words.', async () => {
      const sent = await flushed(
        await insertNotification({ ...about, did: 'did:plc:stranger' }),
        await insertNotification(about),
      )
      expect(sent).toHaveLength(1)
      expect(sent[0]).toMatchObject({
        recipientDid: 'did:plc:recipient',
        title: 'Alice replied to your post',
      })
      expect(JSON.stringify(sent)).not.toContain(AUDIENCE_WORDS)
      await expect(outboxRows()).resolves.toHaveLength(0)
    })

    it('gives a push none of its words.', () => {
      const like = `${AUDIENCE}/did:plc:actor/app.bsky.feed.like/like`
      const publicPost = 'at://did:plc:actor/app.bsky.feed.post/abc'
      expect(snippetUriForRow(notificationRow(about))).toBeUndefined()
      expect(
        snippetUriForRow(
          notificationRow({ recordUri: like, reasonSubject: AUDIENCE_POST }),
        ),
      ).toBeUndefined()
      expect(
        snippetUriForRow(
          notificationRow({ recordUri: publicPost, reason: 'reply' }),
        ),
      ).toBe(publicPost)
    })

    it('is not announced to one who is not a mutual.', async () => {
      await unfollow()
      expect(
        await flushed(
          await insertNotification(about),
          await insertNotification({ ...reply, reasonSubject: null }),
        ),
      ).toEqual([])
      await expect(outboxRows()).resolves.toHaveLength(0)
    })

    it('is not announced once its space was replaced.', async () => {
      await db.db.updateTable('audience_space').set({ active: false }).execute()
      expect(await flushed(await insertNotification(about))).toEqual([])
    })

    it('is not announced while audiences are switched off.', async () => {
      vi.stubEnv('BSKY_AUDIENCE_ENABLED', '')
      expect(await flushed(await insertNotification(about))).toEqual([])
    })

    it('is not announced while no moderation account is named, though the rest is.', async () => {
      vi.stubEnv('MOD_SERVICE_DID', '')
      const sent = await flushed(
        await insertNotification(about),
        await insertNotification(),
      )
      expect(sent).toHaveLength(1)
      expect(sent[0]).toMatchObject({ title: 'Alice liked your post' })
    })

    it('is not announced while it or what it is about is taken down.', async () => {
      for (const uri of [AUDIENCE_REPLY, AUDIENCE_POST, AUDIENCE]) {
        await takedown(uri)
        expect(await flushed(await insertNotification(about))).toEqual([])
        await db.db.deleteFrom('space_takedown').execute()
      }
      expect(await flushed(await insertNotification(about))).toHaveLength(1)
    })

    it('is not announced when it was never written there.', async () => {
      const unwritten = `${AUDIENCE}/did:plc:actor/app.bsky.feed.post/none`
      expect(
        await flushed(
          await insertNotification({ ...about, recordUri: unwritten }),
          await insertNotification({ ...reply, reasonSubject: unwritten }),
        ),
      ).toEqual([])
    })

    it('is not announced as being about a post kept for a community.', async () => {
      const kept =
        'at://did:plc:tenant/space/community.blacksky.feed/main/did:plc:recipient/app.bsky.feed.post/kept'
      expect(
        await flushed(
          await insertNotification({ ...reply, reasonSubject: kept }),
        ),
      ).toEqual([])
      expect(
        await flushed(
          await insertNotification({ ...reply, reasonSubject: null }),
        ),
      ).toHaveLength(1)
    })

    it('is not announced as what a public record is about.', async () => {
      expect(
        await flushed(
          await insertNotification({ reasonSubject: AUDIENCE_POST }),
        ),
      ).toEqual([])
    })

    it('does not hold back what is public.', async () => {
      await unfollow()
      const sent = await flushed(
        await insertNotification(about),
        await insertNotification(),
        await insertNotification({ ...about, did: 'did:plc:stranger' }),
      )
      expect(sent).toHaveLength(1)
      expect(sent[0]).toMatchObject({ title: 'Alice liked your post' })
    })

    it('is not announced in a thread its recipient muted.', async () => {
      const later = `${AUDIENCE}/did:plc:recipient/app.bsky.feed.post/later`
      await insertAudiencePost(later, 'did:plc:recipient', AUDIENCE_POST)
      const told = {
        did: 'did:plc:actor',
        author: 'did:plc:recipient',
        recordUri: later,
        reason: 'reply',
        reasonSubject: AUDIENCE_REPLY,
      } as const
      expect(await flushed(await insertNotification(told))).toHaveLength(1)
      await insertThreadMute('did:plc:actor', AUDIENCE_POST)
      expect(await flushed(await insertNotification(told))).toEqual([])
    })

    it('is asked again each time a push is tried anew.', async () => {
      const row = await insertNotification(about)
      await insertOutbox(row)
      const again = () =>
        pushed((bridge) => bridge.processRetryBatchOnceForTest())
      await takedown(AUDIENCE_REPLY)
      expect(await again()).toEqual([])
      await expect(outboxRows()).resolves.toHaveLength(0)

      await db.db.deleteFrom('space_takedown').execute()
      await insertOutbox(row)
      expect(await again()).toHaveLength(1)
    })
  })

  async function insertAudienceFixtures() {
    await insertCopyFixtures()
    await db.db
      .insertInto('actor')
      .values({
        did: 'did:plc:recipient',
        handle: 'recipient.test',
        indexedAt: now(),
      })
      .execute()
    for (const [creator, subjectDid] of [
      ['did:plc:actor', 'did:plc:recipient'],
      ['did:plc:recipient', 'did:plc:actor'],
    ]) {
      await db.db
        .insertInto('follow')
        .values({
          uri: `at://${creator}/app.bsky.graph.follow/mutual`,
          cid: 'bafyfollowcid',
          creator,
          subjectDid,
          createdAt: now(),
          indexedAt: now(),
        })
        .execute()
    }
    await db.db
      .insertInto('audience_space')
      .values({
        uri: AUDIENCE,
        did: 'did:plc:recipient',
        audience: 'mutuals',
        managingApp: 'did:web:appview.test#blacksky_audience',
        createdAt: now(),
        updatedAt: now(),
      })
      .execute()
    await insertAudiencePost(AUDIENCE_POST, 'did:plc:recipient', null)
    await insertAudiencePost(AUDIENCE_REPLY, 'did:plc:actor', AUDIENCE_POST)
  }

  async function insertAudiencePost(
    uri: string,
    creator: string,
    parent: string | null,
  ) {
    const rkey = uri.split('/').at(-1) as string
    await db.db
      .insertInto('space_record')
      .values({
        uri,
        cid: `bafy${rkey}`,
        spaceUri: AUDIENCE,
        did: creator,
        collection: 'app.bsky.feed.post',
        rkey,
        rev: '3kaudiencerev',
        json: JSON.stringify({ text: AUDIENCE_WORDS }),
        source: 'did:web:syncer.test',
        indexedAt: now(),
      })
      .execute()
    await db.db
      .insertInto('space_post')
      .values({
        uri,
        cid: `bafy${rkey}`,
        spaceUri: AUDIENCE,
        creator,
        replyRoot: parent,
        replyRootCid: parent && 'bafyroot',
        replyParent: parent,
        replyParentCid: parent && 'bafyroot',
        quoteUri: null,
        quoteCid: null,
        invalidReplyRoot: false,
        violatesThreadGate: false,
        violatesEmbeddingRules: false,
        hasThreadGate: false,
        hasPostGate: false,
        createdAt: now(),
        indexedAt: now(),
      })
      .execute()
  }

  // Author actor/profile + subject post rows (regular and community-only)
  // backing the notification fixtures, so hydration can produce enriched copy.
  async function insertCopyFixtures() {
    const now = new Date().toISOString()
    await db.db
      .insertInto('actor')
      .values({
        did: 'did:plc:actor',
        handle: 'alice.test',
        indexedAt: now,
      })
      .execute()
    await db.db
      .insertInto('profile')
      .values({
        uri: 'at://did:plc:actor/app.bsky.actor.profile/self',
        cid: 'bafyprofilecid',
        creator: 'did:plc:actor',
        displayName: 'Alice',
        createdAt: now,
        indexedAt: now,
      })
      .execute()
    await db.db
      .insertInto('post')
      .values({
        uri: 'at://did:plc:recipient/app.bsky.feed.post/root',
        cid: 'bafypostcid',
        creator: 'did:plc:recipient',
        text: 'hello world',
        createdAt: now,
        indexedAt: now,
      })
      .execute()
    await db.db
      .insertInto('community_post')
      .values({
        uri: 'at://did:plc:recipient/community.blacksky.feed.post/comm',
        cid: 'bafycommunitypostcid',
        rkey: 'comm',
        creator: 'did:plc:recipient',
        text: 'community only post',
        createdAt: now,
        indexedAt: now,
      })
      .execute()
    await db.db
      .insertInto('community_post')
      .values({
        uri: `${GATED_SPACE}/did:plc:recipient/app.bsky.feed.post/gated`,
        cid: 'bafygatedpostcid',
        rkey: 'gated',
        creator: 'did:plc:recipient',
        text: 'private feed secret',
        space_uri: 'at://did:plc:tenant/space/community.blacksky.feed/private',
        createdAt: now,
        indexedAt: now,
      })
      .execute()
  }

  async function insertPreferences(
    did: string,
    prefs: Record<string, unknown>,
  ) {
    await db.db
      .insertInto('private_data')
      .values({
        actorDid: did,
        namespace: Namespaces.AppBskyNotificationDefsPreferences.$type,
        key: 'self',
        payload: lexStringify({
          $type: Namespaces.AppBskyNotificationDefsPreferences.$type,
          chat: { include: 'all', push: true },
          follow: { include: 'all', list: true, push: true },
          like: { include: 'all', list: true, push: true },
          likeViaRepost: { include: 'all', list: true, push: true },
          mention: { include: 'all', list: true, push: true },
          quote: { include: 'all', list: true, push: true },
          reply: { include: 'all', list: true, push: true },
          repost: { include: 'all', list: true, push: true },
          repostViaRepost: { include: 'all', list: true, push: true },
          starterpackJoined: { list: true, push: true },
          subscribedPost: { list: true, push: true },
          unverified: { list: true, push: true },
          verified: { list: true, push: true },
          ...prefs,
        }),
        indexedAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      })
      .execute()
  }

  async function insertRawPreferences(did: string, payload: string) {
    await db.db
      .insertInto('private_data')
      .values({
        actorDid: did,
        namespace: Namespaces.AppBskyNotificationDefsPreferences.$type,
        key: 'self',
        payload,
        indexedAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      })
      .execute()
  }

  async function insertOutbox(
    row: NotificationRow,
    overrides: {
      expiresAt?: Date
      status?: string
      updatedAt?: Date
    } = {},
  ) {
    await db.db
      .insertInto('notification_push_outbox')
      .values({
        id: getCourierNotificationId(row),
        notificationId: row.id,
        did: row.did,
        recordUri: row.recordUri,
        recordCid: row.recordCid,
        author: row.author,
        reason: row.reason,
        reasonSubject: row.reasonSubject,
        sortAt: row.sortAt,
        courierNotificationId: getCourierNotificationId(row),
        status: overrides.status ?? 'pending',
        attempts: 0,
        nextAttemptAt: new Date(Date.now() - 1000),
        expiresAt: overrides.expiresAt ?? new Date(Date.now() + 60_000),
        updatedAt: overrides.updatedAt,
      })
      .execute()
  }

  function outboxRows() {
    return db.db
      .selectFrom('notification_push_outbox')
      .selectAll()
      .orderBy('createdAt')
      .execute()
  }

  async function insertBlock(creator: string, subjectDid: string) {
    await db.db
      .insertInto('actor_block')
      .values({
        uri: `at://${creator}/app.bsky.graph.block/${subjectDid}`,
        cid: 'bafyblockcid',
        creator,
        subjectDid,
        createdAt: new Date().toISOString(),
        indexedAt: new Date().toISOString(),
      })
      .execute()
  }

  async function insertMute(
    mutedByDid: string,
    subjectDid: string,
    scope: { onlyReposts?: boolean; onlyQuoteposts?: boolean } = {},
  ) {
    await db.db
      .insertInto('mute')
      .values({
        subjectDid,
        mutedByDid,
        createdAt: new Date().toISOString(),
        onlyReposts: scope.onlyReposts ?? false,
        onlyQuoteposts: scope.onlyQuoteposts ?? false,
      })
      .execute()
  }

  async function insertThreadMute(mutedByDid: string, rootUri: string) {
    await db.db
      .insertInto('thread_mute')
      .values({
        mutedByDid,
        rootUri,
        createdAt: new Date().toISOString(),
      })
      .execute()
  }

  async function takedownActor(did: string) {
    await db.db
      .updateTable('actor')
      .set({ takedownRef: 'takedown-ref' })
      .where('did', '=', did)
      .execute()
  }

  // Parity with the appview's listNotifications suppression: a notification the
  // in-app list hides (block/mute/takedown) must not push author name + snippet.
  it('suppresses the push when the recipient blocks the author', async () => {
    await insertCopyFixtures()
    await insertBlock('did:plc:recipient', 'did:plc:actor')
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('suppresses the push on a block in the reverse direction', async () => {
    await insertCopyFixtures()
    // author blocked the recipient (not the other way around)
    await insertBlock('did:plc:actor', 'did:plc:recipient')
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
  })

  it('suppresses the push when the recipient mutes the author', async () => {
    await insertCopyFixtures()
    await insertMute('did:plc:recipient', 'did:plc:actor')
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
  })

  it('pushes when the recipient has only scoped the mute to reposts', async () => {
    await insertCopyFixtures()
    // a scoped mute restricts the mute to that content rather than muting the
    // account, so listNotifications still shows the notification
    await insertMute('did:plc:recipient', 'did:plc:actor', {
      onlyReposts: true,
    })
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
  })

  it('pushes when the recipient has only scoped the mute to quoteposts', async () => {
    await insertCopyFixtures()
    await insertMute('did:plc:recipient', 'did:plc:actor', {
      onlyQuoteposts: true,
    })
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
  })

  it('suppresses the push when the recipient has muted the thread', async () => {
    await insertCopyFixtures()
    // default notification: like with reasonSubject = the recipient's root post
    await insertThreadMute(
      'did:plc:recipient',
      'at://did:plc:recipient/app.bsky.feed.post/root',
    )
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('suppresses the push when the subject is a reply within a muted thread', async () => {
    await insertCopyFixtures()
    // subject post is a reply whose thread root is muted
    await db.db
      .insertInto('post')
      .values({
        uri: 'at://did:plc:recipient/app.bsky.feed.post/mid',
        cid: 'bafymidcid',
        creator: 'did:plc:recipient',
        text: 'mid-thread post',
        replyRoot: 'at://did:plc:recipient/app.bsky.feed.post/root',
        replyRootCid: 'bafypostcid',
        replyParent: 'at://did:plc:recipient/app.bsky.feed.post/root',
        replyParentCid: 'bafypostcid',
        createdAt: new Date().toISOString(),
        indexedAt: new Date().toISOString(),
      })
      .execute()
    await insertThreadMute(
      'did:plc:recipient',
      'at://did:plc:recipient/app.bsky.feed.post/root',
    )
    const row = await insertNotification({
      reasonSubject: 'at://did:plc:recipient/app.bsky.feed.post/mid',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
  })

  it('suppresses the push when the reason preference is follows-only and the recipient does not follow the author', async () => {
    await insertCopyFixtures()
    await insertPreferences('did:plc:recipient', {
      like: { include: 'follows', list: true, push: true },
    })
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('pushes when the reason preference is follows-only and the recipient follows the author', async () => {
    await insertCopyFixtures()
    await insertPreferences('did:plc:recipient', {
      like: { include: 'follows', list: true, push: true },
    })
    await db.db
      .insertInto('follow')
      .values({
        uri: 'at://did:plc:recipient/app.bsky.graph.follow/f1',
        cid: 'bafyfollowcid',
        creator: 'did:plc:recipient',
        subjectDid: 'did:plc:actor',
        createdAt: new Date().toISOString(),
        indexedAt: new Date().toISOString(),
      })
      .execute()
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
  })

  it('suppresses the push when the author is taken down', async () => {
    await insertCopyFixtures()
    await takedownActor('did:plc:actor')
    const row = await insertNotification()
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([row.id])

    expect(pushNotifications).not.toHaveBeenCalled()
  })

  it('suppresses only the blocked row in a mixed flush', async () => {
    await insertCopyFixtures()
    await insertBlock('did:plc:recipient', 'did:plc:actor')
    const blocked = await insertNotification()
    const allowed = await insertNotification({
      did: 'did:plc:recipient2',
      author: 'did:plc:actor',
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/allowed',
    })
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.flushOnceForTest([blocked.id, allowed.id])

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    expect(req.notifications[0].recipientDid).toBe('did:plc:recipient2')
  })

  it('deletes blocked retry rows without pushing', async () => {
    const row = await insertNotification()
    await insertOutbox(row)
    await insertBlock('did:plc:recipient', 'did:plc:actor')
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).not.toHaveBeenCalled()
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  it('pushes unblocked retry rows and suppresses blocked ones in one batch', async () => {
    await insertCopyFixtures()
    await insertBlock('did:plc:recipient', 'did:plc:actor')
    const blocked = await insertNotification()
    const allowed = await insertNotification({
      did: 'did:plc:recipient2',
      author: 'did:plc:actor',
      recordUri: 'at://did:plc:actor/app.bsky.feed.like/allowed2',
    })
    await insertOutbox(blocked)
    await insertOutbox(allowed)
    const pushNotifications = vi.fn().mockResolvedValue({})
    const bridge = createBridge(pushNotifications)

    await bridge.processRetryBatchOnceForTest()

    expect(pushNotifications).toHaveBeenCalledTimes(1)
    const req = pushNotifications.mock.calls[0][0]
    expect(req.notifications).toHaveLength(1)
    expect(req.notifications[0].recipientDid).toBe('did:plc:recipient2')
    await expect(outboxRows()).resolves.toHaveLength(0)
  })

  // Regression: the retry loop must be crash-isolated. A rejection escaping
  // processRetryBatch() previously reached Node's unhandledRejection handler
  // and exited the whole dataplane process (~1,872 restart cycles). scheduleRetry
  // must swallow the rejection and reschedule instead.
  it('does not let a rejecting retry batch escape the scheduler', async () => {
    const bridge: any = createBridge(vi.fn())
    vi.spyOn(bridge, 'processRetryBatch').mockRejectedValue(
      new Error('canceling statement due to statement timeout'),
    )

    bridge.stopped = false
    bridge.scheduleRetry(0)
    // let the timer fire once
    await new Promise((resolve) => setTimeout(resolve, 10))
    bridge.stopped = true // prevent further rescheduling

    // The tracked promise resolves (rejection was caught), never rejects.
    await expect(bridge.activeRetry).resolves.toBeUndefined()
  })

  // Regression: maintenance sweeps must be bounded. A single unbounded UPDATE
  // over tens of millions of rows crossed statement_timeout, aborted, and
  // bloated the table. With a small batch size the loop must still clear a
  // backlog larger than one batch.
  it('expires a backlog larger than one maintenance batch', async () => {
    const expiredAt = new Date(Date.now() - 60_000)
    for (let i = 0; i < 7; i++) {
      const row = notificationRow({
        recordUri: `at://did:plc:actor/app.bsky.feed.like/stale-${i}`,
      })
      await insertOutbox(row, { status: 'pending', expiresAt: expiredAt })
    }

    const bridge: any = createBridge(vi.fn(), { maintenanceBatchSize: 2 })
    await bridge.processRetryBatchOnceForTest()

    await expect(outboxRows()).resolves.toHaveLength(0)
  })
})

const now = () => new Date().toISOString()

function notificationRow(
  overrides: Partial<NotificationRow> = {},
): NotificationRow {
  return {
    id: 1,
    did: 'did:plc:recipient',
    author: 'did:plc:actor',
    recordUri: 'at://did:plc:actor/app.bsky.feed.like/abc',
    recordCid: 'bafyrecordcid',
    reason: 'like',
    reasonSubject: 'at://did:plc:recipient/app.bsky.feed.post/root',
    sortAt: new Date().toISOString(),
    ...overrides,
  }
}

function testConfig(
  overrides: Partial<NotificationPushBridgeConfig> = {},
): NotificationPushBridgeConfig {
  return {
    enabled: true,
    courierUrl: 'http://courier.test',
    courierHttpVersion: '2',
    courierIgnoreBadTls: false,
    batchSize: 100,
    batchWindowMs: 0,
    courierTimeoutMs: 100,
    retryIntervalMs: 100,
    maxAttempts: 10,
    ttlHours: 24,
    maintenanceBatchSize: 5000,
    ...overrides,
  }
}
