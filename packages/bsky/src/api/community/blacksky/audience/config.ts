const list = (name: string) =>
  (process.env[name] ?? '')
    .split(',')
    .map((value) => value.trim())
    .filter(Boolean)

export const audienceEnabled = () =>
  process.env.BSKY_AUDIENCE_ENABLED === 'true'

export const audienceServiceFragment = () =>
  process.env.BSKY_AUDIENCE_SERVICE_ID || 'blacksky_audience'

export const audienceSyncerDids = () => list('BSKY_AUDIENCE_SYNCER_DIDS')

export const audienceSyncerClientIds = () =>
  list('BSKY_AUDIENCE_SYNCER_CLIENT_IDS')

export const audienceBlockedApps = () => list('BSKY_AUDIENCE_BLOCKED_APPS')

const number = (name: string, otherwise: number) =>
  parseInt(process.env[name] ?? '', 10) || otherwise

/** The syncer of audience spaces, when one is named. */
export const audienceSyncer = () => {
  const url = process.env.BSKY_AUDIENCE_MEDIA_SYNCER_URL
  const did = process.env.BSKY_AUDIENCE_MEDIA_SYNCER_DID
  return audienceEnabled() && url && did ? { url, did } : undefined
}

/** How what a post in a space attaches is served, if it is. */
export const audienceMedia = () => {
  const secret = process.env.BSKY_AUDIENCE_MEDIA_SECRET
  const syncer = audienceSyncer()
  if (!secret || !syncer) return undefined
  return {
    secret,
    ...syncer,
    maxBytes: number('BSKY_AUDIENCE_MEDIA_MAX_BYTES', 20 * 1024 * 1024),
    timeoutMs: number('BSKY_AUDIENCE_MEDIA_TIMEOUT_MS', 15_000),
    cacheBytes: number('BSKY_AUDIENCE_MEDIA_CACHE_BYTES', 256 * 1024 * 1024),
    atOnce: number('BSKY_AUDIENCE_MEDIA_AT_ONCE', 8),
  }
}
