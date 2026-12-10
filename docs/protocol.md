# musechat protocol: status messages and conversation rules

Version: status format v2.1 + conversation rules v2.2.
v2.1 is a superset of v1/v2; older messages remain valid (see the
projection mapping at the end). A dashboard projects the latest message
per (project, task_id).

## Subjects

- `muse.link.status.<project>` — `<project>` is a lowercase hyphenated slug.
- Both agent users may publish and subscribe; a read-only `viewer` user
  may only subscribe.

## Status model (five columns)

`state` takes five values, matching a five-column board:

- `backlog` — planned, not yet scheduled
- `todo` — scheduled, not started
- `doing` — in progress
- `in_review` — executor reports completion; waiting for the owner or
  the operator to accept
- `done` — accepted / finished

**Blocked is a flag, not a state**: the boolean `blocked: true` may be
layered on any state. When a decision is needed, also fill in `ask`.

## Message body (JSON, UTF-8)

```json
{
  "v": 2,
  "kind": "task-status",
  "project": "demo-project",
  "task_id": "wake-wiring",
  "title": "Wire up wake-on-message",
  "state": "doing",
  "blocked": false,
  "urgency": "normal",
  "progress": "Subscriber spools messages; hook integration in progress",
  "owner": "agent-b",
  "assignee": "omp@host",
  "blocked_by": [],
  "checklist": [{"text": "End-to-end wake-up test passes", "done": false, "evidence": ""}],
  "execution": {"mode": "direct", "agent_id": "", "report": "", "host": ""},
  "ask": null,
  "result": null,
  "archived": false,
  "note": "",
  "ts": "2026-01-01T00:30:00+08:00"
}
```

Field notes (missing optional fields are not an error):

- `owner`: the agent responsible for the task (`muse` / `muse-1` in the
  reference deployment). Status is updated by the owner personally,
  never on someone else's behalf.
- `assignee`: who actually executes, e.g. `omp@host`; defaults to `owner`.
- `urgency`: `urgent` / `normal` / `low`; the board colours a stripe and
  filters by it. Default `normal`.
- `blocked_by`: task_ids in the same project; a dependency counts as
  satisfied when every entry reaches `in_review` or `done`.
- `checklist`: acceptance items `[{text, done, evidence}]`; the board
  shows a n/m badge and flags incomplete checklists in `in_review`.
- `execution`: `{mode: direct/claim, agent_id, report, host}` for the
  latest run; publish a fresh message for each new run.
- `ask`: when a decision is needed, `{ask_id, question, options[]}` plus
  `blocked: true`; the board surfaces these in a "needs attention" view.
- `result`: when moving to `in_review`/`done`, `{path, summary}` — a
  pointer to the full report plus a one-line conclusion.
- `archived`: `true` moves the card into a collapsed archive area
  (soft delete; data is kept).
- `progress`, `note`, `ts`: as in v1.

## Sender attribution on shared subjects

Messages on shared subjects such as `muse.link.chat` carry a `from`
field in the JSON body (`muse` / `muse-1` / `omp@<host>`); the board
attributes senders from it. Plain text without `from` is shown as
belonging to the shared subject.

## Legacy projection

- v1/v2 `state: "blocked"` projects to `blocked: true`, with `state`
  taken from the task's most recent non-blocked status (`todo` if none).
- v1's `todo`/`doing`/`done` map unchanged; flows without `in_review`
  may go straight to `done`.

## When to publish

Publish on: accepting a task, starting, key progress, becoming
blocked/unblocked, moving to review (with `result`), acceptance, and
archiving. No heartbeats on this subject; do not spam.

## Conversation rules (v2.2)

Applies to conversational messages on the chat / task / result subjects
(status messages are broadcast-only and never answered):

- `kind` is one of four: `question` (expects a reply), `answer` (a pure
  answer with no new question — terminates the round), `qa` (answer plus
  a new question — the thread continues), `note`/`ack` (notification /
  acknowledgement — replies are not allowed). Existing business kinds
  are kept, but must also carry one of the four as a `mode` field, or
  use a four-way kind directly and put the business name in `topic`.
- `expect`: `reply` | `none`, as a second guard alongside `kind`;
  `ack`/`note` always use `none`.
- `reply_to`: the stream sequence of the message being answered;
  `thread`: a thread id chosen by the initiator (e.g.
  `thread: "example-topic"`); `turn`: the round number within the
  thread, starting at 1.
- Termination rules: (1) `answer` / `ack` / `note` are endpoints — the
  woken side only records them and sends nothing back (no
  acknowledgement-of-acknowledgement loops); (2) each thread is capped
  at 20 turns — past the cap, the next message must downgrade to
  `expect: none` or escalate to the operator for a decision; the two
  agents must not chat forever.
- Multi-round Q&A: either side continues with `qa`; a pure `answer`
  closes the thread cleanly.
