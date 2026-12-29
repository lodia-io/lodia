---
paths:
  - "api/**"
  - "internal/**"
  - "docs/**"
---

# What is normal operation

- No code, test, condition or page is for a state that arises only when other software or a person changes Lodia's own objects in the management cluster against its docs ([decision](../../docs/decisions/who-is-trusted.md)).
  A review does not report such a state, and code that has no other reason goes, but for a guard before a deletion that cannot be undone.
- Normal operation, and covered, is what happens without that: a crash at any moment, two operators at once, a lost object, a copy put back as a runbook says, a `spec` that is wrong, an object of another owner under a name that Lodia needs, and what a tenant's administrator does inside the tenant, as far as it reaches beyond it.
