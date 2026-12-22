---
'@atproto/bsky': minor
'@atproto/dev-env': patch
---

Show the labels written in an audience space on its posts, and hide what a `!takedown` label by the moderation account or the space's owner takes down. The data plane does not start with audiences on and no moderation account named in `MOD_SERVICE_DID`, and reads nothing in a space while none is named. The one who wrote a post in an audience space is given their own link to its images, which works while they can still see the post
