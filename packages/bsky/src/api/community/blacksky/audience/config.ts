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
