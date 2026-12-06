---
'@atproto/bsky': minor
---

Add `community.blacksky.moderation.createSpaceReport`, which checks the reporter can read the space and files the report with Acorn Auth instead of Ozone. `applyLabel` and `removeLabel` accept posts in the Blacksky space and write or delete their label records through Acorn Auth, never Ozone. `deletePost` lets an author delete their own Blacksky space post without current membership.
