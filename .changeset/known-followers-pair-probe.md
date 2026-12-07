---
'@atproto/bsky': patch
---

Look up sampled known followers by exact follow pairs so the query plan does not depend on table statistics, and bound the lookup with a statement timeout
