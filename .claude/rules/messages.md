---
paths:
  - "**/*.go"
---

# Messages

- A condition or an event says what is wrong with which object, kind and name, why, and what a person does ([decision](../../docs/decisions/messages-say-what-to-do.md)).
  Where Lodia goes on by itself, it says what it waits for and orders nothing.
- An order can be followed in that state, and deletes nothing that another may need.
  A message gives one, so it quotes a failed `Backup` without that one's (`restore.Why`).
- No message sends its reader to Lodia's log, and no code decides by a condition's message.
- What a tenant, a webhook, a pod or a store (`objectstore.Quote`) answers goes through `internal/apistatus`: one line, cut with a mark, without what differs from try to try, since each other message is a write.
- No value of a Secret, also not in a library's or webhook's words (`apistatus.OfSecret`).
- Some 30 words; more stands on a page that the message links.
- A duration is 15m or 24h (`duration.HumanDuration`), a time RFC 3339 in UTC; the configuration's values keep their form.
- No Go name or inner word of Lodia, such as "grant".
- A rule of the schema says what the value must be, with an example where its form is not plain; `items:XValidation` has the API server name the item.
- An error says what was being done, in lower case, without a full stop or "failed to"; a layer wraps it only to add an object or a step.
  It is logged or returned, never both.
- A line of the log is constant and in lower case, its values under lowerCamelCase keys.
  The line `condition changed` stands beside each event, by the logger of ctx, which has to name the object.
- A wait or a failing probe is no Error: a probe's line is V(1), and `internal/faillog` writes a wait's cause once a minute at most.
- A page or a test that quotes a message changes with it.
