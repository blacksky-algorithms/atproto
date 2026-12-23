import { describe, expect, it } from 'vitest'
import {
  type AccessFacts,
  appMayRead,
  decideAccess,
} from '../../src/api/community/blacksky/audience/decide.js'

const OWNER = 'did:plc:alice'
const BOB = 'did:plc:bob'
const MOD = 'did:plc:mod'
const OURS = 'https://ours.example/client-metadata.json'
const THEIRS = 'https://theirs.example/client-metadata.json'
const BAD = 'https://bad.example/client-metadata.json'

const settings = { modDid: MOD, syncerClientIds: [OURS], blockedApps: [BAD] }
const SPACE = { spaceDid: OWNER, audience: 'mutuals' }

const facts = (over: Partial<AccessFacts> = {}): AccessFacts => ({
  registered: true,
  active: true,
  mayAccess: false,
  wasWriter: false,
  ownerBlocksMod: false,
  appsJson: '',
  ...over,
})

const apps = (rule: Record<string, unknown>) => JSON.stringify(rule)

const answer = (
  question: { repo?: string; clientId?: string },
  {
    audience = 'mutuals',
    ...over
  }: Partial<AccessFacts> & {
    audience?: string
  } = {},
) => {
  const { read, write } = decideAccess(
    { ...SPACE, audience, ...question },
    facts(over),
    settings,
  )
  return { read, write }
}

describe('which apps may read', () => {
  it.each([
    ['an app that does not say who it is', '', undefined, false],
    ['any named app, with no rule', '', THEIRS, true],
    ['an app we block by default', '', BAD, false],
    ['an app the owner blocks', apps({ block: [THEIRS] }), THEIRS, false],
    [
      'a default-blocked app the owner allows',
      apps({ allow: [BAD] }),
      BAD,
      true,
    ],
    [
      'an app left out of the only ones allowed',
      apps({ onlyAllowed: true, allow: [OURS] }),
      THEIRS,
      false,
    ],
    [
      'an app among the only ones allowed',
      apps({ onlyAllowed: true, allow: [THEIRS] }),
      THEIRS,
      true,
    ],
    [
      'any app, when only none are allowed',
      apps({ onlyAllowed: true }),
      OURS,
      false,
    ],
    [
      'an app both allowed and blocked',
      apps({ allow: [THEIRS], block: [THEIRS] }),
      THEIRS,
      false,
    ],
    ['a rule that is not JSON', '{', THEIRS, true],
    ['a rule that is not an object', '[1]', THEIRS, true],
    ['a rule that is null', 'null', BAD, false],
    [
      'a rule whose lists are not lists',
      apps({ onlyAllowed: 'yes', allow: THEIRS, block: { 0: THEIRS } }),
      THEIRS,
      true,
    ],
    [
      'a rule whose entries are not text',
      apps({ block: [1, null] }),
      THEIRS,
      true,
    ],
  ])('%s', (_name, appsJson, clientId, expected) => {
    expect(appMayRead(appsJson, clientId, [BAD])).toBe(expected)
  })
})

describe('who may read and write', () => {
  it('lets the owner do both, whatever else is so.', () => {
    const closed = {
      registered: false,
      active: false,
      appsJson: apps({ onlyAllowed: true }),
    }
    expect(answer({ repo: OWNER }, closed)).toEqual({ read: true, write: true })
    expect(answer({ repo: OWNER, clientId: BAD }, closed)).toEqual({
      read: true,
      write: true,
    })
  })

  it('lets a mutual write, and read through an app that may.', () => {
    const mutual = { mayAccess: true }
    expect(answer({ repo: BOB, clientId: THEIRS }, mutual)).toEqual({
      read: true,
      write: true,
    })
    expect(answer({ repo: BOB }, mutual)).toEqual({ read: false, write: true })
    expect(answer({ repo: BOB, clientId: BAD }, mutual)).toEqual({
      read: false,
      write: true,
    })
  })

  it('lets someone who was a mutual keep writing, and no longer read.', () => {
    expect(
      answer({ repo: BOB, clientId: THEIRS }, { wasWriter: true }),
    ).toEqual({ read: false, write: true })
  })

  it('refuses anyone else.', () => {
    expect(answer({ repo: BOB, clientId: THEIRS })).toEqual({
      read: false,
      write: false,
    })
  })

  it.each([
    ['is not registered', { registered: false }],
    ['was replaced', { active: false }],
  ])('refuses a mutual in a space that %s.', (_name, state) => {
    expect(
      answer({ repo: BOB, clientId: THEIRS }, { mayAccess: true, ...state }),
    ).toEqual({ read: false, write: false })
  })

  it('remembers only someone who may write now.', () => {
    const remembered = (over: Partial<AccessFacts>, repo: string = BOB) =>
      decideAccess({ ...SPACE, repo }, facts(over), settings).currentWriter
    expect(remembered({ mayAccess: true })).toBe(true)
    expect(remembered({ wasWriter: true })).toBe(false)
    expect(remembered({ mayAccess: true, active: false })).toBe(false)
    expect(remembered({ mayAccess: true, registered: false })).toBe(false)
    expect(remembered({}, MOD)).toBe(false)
    expect(remembered({ mayAccess: true }, OWNER)).toBe(false)
  })

  it('lets the moderation account write and not read.', () => {
    expect(answer({ repo: MOD, clientId: THEIRS })).toEqual({
      read: false,
      write: true,
    })
  })

  it('treats the moderation account no differently when it is a mutual.', () => {
    const mutual = { mayAccess: true, wasWriter: true }
    const asked = (over: Partial<AccessFacts>) =>
      decideAccess(
        { ...SPACE, repo: MOD, clientId: THEIRS },
        facts({ ...mutual, ...over }),
        settings,
      )
    expect(asked({})).toMatchObject({
      read: false,
      write: true,
      currentWriter: false,
    })
    expect(asked({ ownerBlocksMod: true })).toMatchObject({
      read: false,
      write: false,
    })
    expect(asked({ active: false })).toMatchObject({ write: false })
  })

  it('does not take a request that names nobody for the moderation account.', () => {
    const unset = { ...settings, modDid: '' }
    expect(decideAccess({ ...SPACE, repo: '' }, facts(), unset)).toMatchObject({
      read: false,
      write: false,
    })
    expect(decideAccess(SPACE, facts(), unset)).toMatchObject({
      read: false,
      write: false,
    })
  })

  it.each([
    ['the owner blocks', { ownerBlocksMod: true }],
    ['the space is not registered', { registered: false }],
    ['the space was replaced', { active: false }],
  ])('refuses the moderation account when %s.', (_name, state) => {
    expect(answer({ repo: MOD }, state)).toEqual({ read: false, write: false })
  })

  it('lets our syncer read and never write.', () => {
    expect(answer({ clientId: OURS })).toEqual({ read: true, write: false })
    expect(answer({ clientId: OURS }, { mayAccess: true })).toEqual({
      read: true,
      write: false,
    })
  })

  it.each([
    ['the owner leaves our app out', { appsJson: apps({ block: [OURS] }) }],
    ['the space is not registered', { registered: false }],
    ['the space was replaced', { active: false }],
  ])('refuses our syncer when %s.', (_name, state) => {
    expect(answer({ clientId: OURS }, state)).toEqual({
      read: false,
      write: false,
    })
  })

  it('refuses a request that names no account, from anyone else.', () => {
    expect(answer({ clientId: THEIRS })).toEqual({ read: false, write: false })
    expect(answer({})).toEqual({ read: false, write: false })
    expect(answer({ repo: '' })).toEqual({ read: false, write: false })
  })

  it('says whether the app may read, for the record of who asked.', () => {
    const allowed = (clientId?: string) =>
      decideAccess({ ...SPACE, repo: BOB, clientId }, facts(), settings)
        .appAllowed
    expect(allowed(THEIRS)).toBe(true)
    expect(allowed(BAD)).toBe(false)
    expect(allowed()).toBe(false)
  })
})

describe('a space of lists', () => {
  const lists = { audience: 'lists', mayAccess: true, wasWriter: true }

  it('is read and written by its owner.', () => {
    expect(answer({ repo: OWNER, clientId: OURS }, lists)).toEqual({
      read: true,
      write: true,
    })
  })

  it('is read by the syncer.', () => {
    expect(answer({ clientId: OURS }, lists)).toEqual({
      read: true,
      write: false,
    })
  })

  it.each([
    ['a mutual', BOB],
    ['the moderation account', MOD],
  ])('is neither read nor written by %s.', (_who, repo) => {
    expect(answer({ repo, clientId: OURS }, lists)).toEqual({
      read: false,
      write: false,
    })
  })

  it("is its owner's alone when what it is for is not known.", () => {
    expect(
      answer({ repo: BOB, clientId: OURS }, { ...lists, audience: 'other' }),
    ).toEqual({ read: false, write: false })
  })
})

describe('a space for close friends', () => {
  it('is read and written by one who may see it, as a mutuals space is.', () => {
    const over = { audience: 'close-friends', mayAccess: true }
    expect(answer({ repo: BOB, clientId: OURS }, over)).toEqual({
      read: true,
      write: true,
    })
    expect(answer({ repo: MOD, clientId: OURS }, over).write).toBe(true)
  })
})
