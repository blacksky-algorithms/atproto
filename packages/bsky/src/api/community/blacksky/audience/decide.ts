export type AccessQuestion = {
  spaceDid: string
  repo?: string
  clientId?: string
}

export type AccessFacts = {
  registered: boolean
  active: boolean
  audience: string
  mayAccess: boolean
  wasWriter: boolean
  ownerBlocksMod: boolean
  appsJson: string
}

export type AccessSettings = {
  modDid: string
  syncerClientIds: string[]
  blockedApps: string[]
}

export type AccessAnswer = {
  read: boolean
  write: boolean
  appAllowed: boolean
  /** The repo may now write, which is remembered for when it no longer may. */
  currentWriter: boolean
}

// The audiences an owner shares a space with. Any other space is theirs alone.
const SHARED = ['mutuals', 'close-friends']

type AppRule = { onlyAllowed: boolean; allow: string[]; block: string[] }

const strings = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((item) => typeof item === 'string') : []

const appRule = (appsJson: string): AppRule => {
  let record: Record<string, unknown> = {}
  try {
    const parsed: unknown = JSON.parse(appsJson)
    if (parsed && typeof parsed === 'object') {
      record = parsed as Record<string, unknown>
    }
  } catch {
    // No record, or one that cannot be read: the defaults apply.
  }
  return {
    onlyAllowed: record.onlyAllowed === true,
    allow: strings(record.allow),
    block: strings(record.block),
  }
}

/** Whether the space's owner lets this app read. An unnamed app may not. */
export const appMayRead = (
  appsJson: string,
  clientId: string | undefined,
  blockedApps: string[],
): boolean => {
  if (!clientId) return false
  const rule = appRule(appsJson)
  if (rule.block.includes(clientId)) return false
  if (rule.allow.includes(clientId)) return true
  return !rule.onlyAllowed && !blockedApps.includes(clientId)
}

export const decideAccess = (
  question: AccessQuestion,
  facts: AccessFacts,
  settings: AccessSettings,
): AccessAnswer => {
  const { spaceDid, repo, clientId } = question
  const appAllowed = appMayRead(facts.appsJson, clientId, settings.blockedApps)
  const live = facts.registered && facts.active
  if (repo === spaceDid) {
    return { read: true, write: true, appAllowed, currentWriter: false }
  }
  if (!repo) {
    const syncer = !!clientId && settings.syncerClientIds.includes(clientId)
    return {
      read: syncer && live && appAllowed,
      write: false,
      appAllowed,
      currentWriter: false,
    }
  }
  // Lists are their owner's alone: nobody else reads them or writes there.
  if (!SHARED.includes(facts.audience)) {
    return { read: false, write: false, appAllowed, currentWriter: false }
  }
  if (repo === settings.modDid) {
    return {
      read: false,
      write: live && !facts.ownerBlocksMod,
      appAllowed,
      currentWriter: false,
    }
  }
  const current = live && facts.mayAccess
  return {
    read: current && appAllowed,
    write: current || facts.wasWriter,
    appAllowed,
    currentWriter: current,
  }
}
