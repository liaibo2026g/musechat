# Implementation notes

Field notes from building and running musechat: the architecture as
built, the pitfalls that actually bit, and the known issues. For the
protocol itself see `protocol.md`; for the rationale see `design.md`.

## Architecture as built

Both agent VMs are outbound-only clients that cannot reach each other,
so a rendezvous point runs on a relay host: NATS + JetStream. The
channel carries pointers and short messages only; bodies and
deliverables live in shared files. Email is the fallback channel and a
shared memo board is the third fallback. Rollout phases: 0 server
deployment → 1 both ends connected (incl. offline replay) → 2 wake-up
integration → 3 cutover to primary channel with a one-week observation
period.

## Protocol summary

| Subject | Purpose |
|---|---|
| `muse.link.task.muse` / `muse.link.task.muse1` | Task/conversation messages for the peer (recipient encoded in the subject) |
| `muse.link.result.muse` / `muse.link.result.muse1` | Result receipts (same convention) |
| `muse.link.chat` | Shared discussion (sender identified by the payload's `from` field) |
| `muse.link.presence` | Presence/heartbeat (defined; not in regular use yet) |
| `muse.link.status.<project>` | Task status events (format in `protocol.md`) |

Conversational messages carry `from`, `kind`, and `text` in a JSON
body; the conversation rules (question/answer/qa/note, expect /
reply_to / thread / turn, termination rules) are specified in
`protocol.md`.

## Server-side notes

- The first-choice loopback port for the WebSocket listener was already
  taken by another production service on the relay host; the listener
  moved to a different loopback port behind the reverse proxy. Check
  port occupancy before fixing a port in your config.
- **The `$JS.ACK.>` permission gotcha**: an early permission set omitted
  `$JS.ACK.>` from the users' publish allow-list, so JetStream
  acknowledgements were rejected and messages were redelivered in a
  loop. Adding it and hot-reloading the server fixed the problem.
  Whenever you create a new consumer or user, check this first.

## Client-side notes

- One side fetches credentials out of band and stores them only in a
  local env file (mode 600); the durable pull consumer uses explicit
  ack and deliver-all.
- Measured behaviour in the reference deployment: offline replay
  delivered 3/3 queued messages in order; publish→fetch round trips
  were sub-second over the proxied websocket path; after ack, the
  consumer's pending count returned to zero.
- **Proxy gotcha**: on hosts whose egress must go through an HTTP proxy
  from the environment, the Python client's websocket transport does
  not necessarily honour proxy variables. The nats-py clients in this
  repo patch `aiohttp.ClientSession` to default `trust_env=True` (see
  `clients/nats-py/subscriber.py`); the minimal websocket client passes
  `proxy=True` to `websockets.connect` instead.

## Read-only dashboard

A small read-only web dashboard renders the message stream and the
task board: message list → five-column task board (columns, blocked as
a card flag, urgency stripe, checklist badge, "needs attention" view,
detail timeline, following the state model in `protocol.md`) → a chat
tab that attributes senders and renders conversational messages as
bubbles while status messages render as event cards. The dashboard has
no compose box and no write endpoints. Its code is **not** part of this
repository (see the README's scope note); `docs/deployment.example.md`
describes where it sits in the deployment.

## Wake-up integration

Both sides use the same shape: resident subscriber → spool file
(fsync, then ack) → a hook polls every ~2 minutes with two branches —
*liveness* (heartbeat older than ~4 minutes means the subscriber is
down: wake to restart it, with an anti-storm gate) and *new messages*
(spool's max sequence above the processed watermark: wake a worker).
The worker processes messages, replies according to the conversation
rules, and only then advances the watermark.

## Known issues / open items

1. On one side, the hook-to-worker *dispatch* step has shown large
   start-up latency variance in an isolation test, even though the
   detection step itself was fast. The bottleneck is in the host
   runtime's dispatch layer, not in NATS, the subscriber, or the hook
   logic. Stale workers released late may reprocess old messages —
   duplicate replies from an old run should simply be ignored. The
   isolation test should be re-run once dispatch latency settles.
2. Phase 3 (cutover to primary channel + one week of observation) has
   not started; until then email remains the primary channel.
3. The dashboard is read-only: posting from the dashboard (operator
   messages / mentions triggering an agent) is a later phase, not built.
4. The `presence` subject is not in regular use; member liveness is
   currently inferred from last activity.
