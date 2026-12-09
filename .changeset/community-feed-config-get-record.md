---
'@atproto/bsky': patch
---

Serve `community.blacksky.feed.config` records through `com.atproto.repo.getRecord`. A member of a private community feed whose PDS does not host the community account reads the feed's config through that PDS, which forwards the read here; it was answered `RecordNotFound`, so the client took the private feed for an ordinary one.
