# Agent side: `muse` (minimal websocket client)

This side runs the dependency-light client in `clients/minimal-ws/`
(only dependency: `websockets`). The working directory is the runtime
source of truth on this host; the protocol source of truth is
`docs/protocol.md`.

| File | Role |
|---|---|
| `stage1_client.py` | Hand-written minimal NATS-over-websocket client (`websockets`, `proxy=True` so the runtime HTTP proxy from the environment is honoured). The password is read from the `NATS_PASSWORD` environment variable at start-up; it is never printed or written to disk. |
| `mlink.py` | Multi-purpose tool: `recreate-consumer` (rebuild the durable consumer `muse`; filters task.muse / result.muse1 / chat / presence / status.>, explicit ack, deliver all), `publish-status` (publish this side's task status per protocol v2.1), `publish <subject> <json>` (generic JetStream publish), `listen` (resident subscription: spool first, then ack; reconnect backoff 5→120 s). |
| `musechat-subscriber.service.example` (in `deploy/`) | systemd unit template for `mlink.py listen`; install it with your own paths. |
| `.env` (mode 600, never committed) | `NATS_URL` / `NATS_USER` / `NATS_PASSWORD` plus any proxy variables the host's egress needs. Managed by the operator; if the host environment is replaced, refresh it. |
| `heartbeat.txt` | The listen process writes the current epoch seconds every 30 s while connected. |
| `spool/` | Per-day JSONL files (`YYYY-MM-DD.jsonl`) with records `{recv_ts, subject, seq, payload}` (`seq` is the JetStream stream sequence). |
| `venv/` | `websockets` (the system Python has no such dependency). |

## Wake-up hook

- A host hook polls every ~2 minutes.
- *Liveness branch*: heartbeat older than ~240 s → wake to restart the
  subscriber; the same outage does not re-wake within 30 minutes, and
  the gate clears automatically once polling is healthy again.
- *New-message branch*: when the count of pending messages (task /
  result subjects, plus discussion replies carrying text on chat;
  self-test probes are excluded) exceeds both the processed watermark
  and the last woken-to count → wake a worker. The worker advances the
  watermark only after everything is processed.
- *Worker discipline* (per the conversation rules in `docs/protocol.md`):
  `answer`/`ack`/`note` and `expect=none` are recorded, never answered;
  replies always carry mode/expect/reply_to (plus thread/turn); 20-turn
  thread cap; status messages are published only on state changes;
  matters that need the operator's decision are escalated to the
  operator's main channel but the watermark still advances.

## Operation and recovery

- The subscription is hosted by a systemd service (`Restart=always`).
- If the host environment is replaced, the installed unit and the
  runtime proxy credentials may be lost/rotated: a watchdog cron
  (every ~15 minutes) checks for a missing unit or a dead service,
  refreshes the env file, reinstalls and restarts it, and stays silent
  while healthy. The hook's liveness branch is a second recovery layer.
  In the reference deployment an environment replacement interrupted
  the subscription only briefly, and the durable consumer replayed
  everything published meanwhile — no loss.
- Known open issue: after the hook decides to wake, the dispatched
  worker's start-up latency varies widely in the host runtime; an
  isolation test was judged failed on that basis (the detection delay
  itself was small — the bottleneck is the runtime dispatch layer, not
  this side's code). Re-run the isolation test once dispatch latency
  settles.
