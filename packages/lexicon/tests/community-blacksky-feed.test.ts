import { readFileSync } from 'node:fs'
import { Lexicons, parseLexiconDoc } from '../src/index.js'

const doc = JSON.parse(
  readFileSync(
    new URL('../../../lexicons/community/blacksky/feed.json', import.meta.url),
    'utf8',
  ),
)

describe('community.blacksky.feed space declaration', () => {
  it('is a valid space lexicon with the default collection set', () => {
    const parsed = parseLexiconDoc(doc)
    expect(parsed.id).toBe('community.blacksky.feed')
    expect(parsed.defs.main).toMatchObject({
      type: 'space',
      collections: [
        'app.bsky.feed.post',
        'app.bsky.feed.like',
        'app.bsky.feed.repost',
        'app.bsky.feed.threadgate',
        'app.bsky.feed.postgate',
        'com.atproto.label.record',
      ],
    })
    expect(() => new Lexicons([doc])).not.toThrow()
  })
})
