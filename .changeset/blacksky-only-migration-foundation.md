---
'@atproto/bsky': minor
---

Prepare Blacksky Only for permissioned spaces: project each `projectRecords` batch in one transaction, skip backfilled copies of legacy posts, enforce legacy threadgates and postgates on space replies and quotes, notify legacy authors of space replies and quotes, let removed members delete their own posts, hide posts of taken-down or deactivated authors, project allowlisted same-space `com.atproto.label.record`s, return `tags` on community post views, mix the Blacksky space into community timelines, author feeds and threads, and refuse `submitPost` with `UpdateRequired` behind the `blacksky_only_migration` gate.
