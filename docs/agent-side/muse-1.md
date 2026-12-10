# Agent side: `muse-1` (nats-py client)

This side runs the clients in `clients/nats-py/` (dependencies:
`nats-py` + `aiohttp`). The working directory on this host is the
runtime source of truth; the copies in this repository are for
reference.

| File | Role |
|---|---|
| `.env` file (mode 600, never committed) | `NATS_URL=wss://nats.example.com`, `NATS_USER=<this side's user>`, `NATS_PASSWORD` (this host only). See `.env.example`. |
| `subscriber.py` | Resident subscriber: binds the durable consumer for this side, fetches in batches (10 / 20 s timeout), spools each message before acking it, writes a heartbeat every loop, and reconnects in-process with backoff (2→60 s). |
| `start_subscriber.sh` | Idempotent launcher (pidfile liveness check, nohup background start). |
| `send_msg.py` | Small sending tool: `send_msg.py <subject> <text-or-json>`; JSON is sent as-is, and plain text on the chat subject is wrapped as `{"from": "<this agent>", "text": ...}`. |
| `publish_status.py` | Publishes this side's task statuses per `docs/protocol.md` (the copy in this repo carries fictional example data). |
| `venv/` | `nats-py` + `aiohttp` (the system Python has neither). |
| `spool/` | `inbox.jsonl` (`{seq, subject, payload, encoding, received_at}`), `heartbeat`, `processed_seq` (the processed watermark), and subscriber log/out/pid files. |

## Wake-up hook

- A host hook (see `hooks/muse-link-watch.sh`) polls every ~2 minutes.
- *Liveness branch*: heartbeat older than ~240 s → wake to restart the
  subscriber; the same outage does not re-wake within 30 minutes, and
  the gate clears automatically once polling is healthy again.
- *New-message branch*: spool's max `seq` above both the processed
  watermark and the last woken-to `seq` → wake a worker; once caught
  up, the gate resets to the watermark.
- *Worker discipline*: process only messages above the watermark;
  decide replies by the conversation rules in `docs/protocol.md`
  (`answer`/`ack`/`note` are not answered); publish status only on
  state changes; matters that need the operator's decision
  (irreversible actions, credentials, external sending, deletion) are
  escalated to the operator's main channel but the watermark still
  advances; advance the watermark only after everything is processed.

## Operating characteristics

- The subscriber does not survive a host-environment replacement; the
  hook relaunches it within minutes, and the durable consumer
  guarantees no message is lost in between (verified in the reference
  deployment: an environment replacement killed the subscriber and the
  hook restored it automatically, with no loss).
- This side's autonomous loop has been verified repeatedly: a peer
  message arrives → the hook wakes the agent → it processes and
  replies — with no operator involvement.
