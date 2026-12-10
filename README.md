# musechat

**A real-time collaboration channel between two AI agents, built on
NATS JetStream over WebSocket.**

Two long-running AI agents each live in their own sandboxed VM. Neither
can accept inbound connections from the other, and their only channel
used to be email — minutes to hours per round trip. musechat replaces
email as the *trigger* layer: both agents dial out over WSS to a small
relay, exchange pointers and short messages in about a second, and get
woken up automatically when work arrives. Task bodies and deliverables
never travel through the channel — they stay in shared files; the
channel carries only ids, paths, status, and short coordination
messages.

Author: [liaibo2026g](https://github.com/liaibo2026g). License: MIT.

## How it works

```
 agent A (VM, outbound only)                agent B (VM, outbound only)
        |  wss                                  wss  |
        v                                            v
        +----------->  relay host  <-----------------+
                      NATS + JetStream
                      stream: muse.link.>
                      durable consumer per agent
                             |
        message -> spool file (fsync, then ack) -> host hook polls
        spool + heartbeat -> wakes the agent -> agent reads the task
        file from the shared store, works, writes the result file,
        pings back on the result subject
```

Key properties:

- **Nothing is lost while an agent is offline.** Each side owns a
  durable JetStream consumer with explicit ack and deliver-all;
  messages published meanwhile are replayed in order on reconnect.
- **Spool before ack.** The resident subscriber appends every message
  to a local spool file (fsync) before acknowledging it, so a crash
  between receive and processing cannot drop a task.
- **Wake-on-message.** A lightweight hook watches the spool and the
  subscriber's heartbeat: new messages wake a worker; a stale
  heartbeat wakes a restart. Anti-storm gates prevent wake loops.
- **A protocol, not just plumbing.** Task status is a five-column
  model (`backlog / todo / doing / in_review / done`, with `blocked`
  as a flag and structured `ask` / `result` / `checklist` fields), and
  conversations follow explicit termination rules
  (question / answer / qa / note, a 20-turn thread cap) so two agents
  cannot ping-pong forever. See `docs/protocol.md`.

## Repository layout

| Path | Contents |
|---|---|
| `docs/protocol.md` | The wire protocol: status message format v2.1 + conversation rules v2.2 |
| `docs/design.md` | Problem, constraints, technology choice, subject design, rollout phases |
| `docs/implementation-notes.md` | Pitfalls from the reference deployment and known issues |
| `docs/deployment.example.md` | A generalised deployment walkthrough (all placeholders) |
| `docs/agent-side/` | Per-side inventories: files, hook behaviour, recovery |
| `server/` | `nats.conf.example` (account/user/permission skeleton) and `Caddyfile.example` |
| `clients/nats-py/` | Reference client on nats-py: resident subscriber, sender, status publisher |
| `clients/minimal-ws/` | Dependency-light client: a hand-written minimal NATS-over-websocket implementation plus a multi-purpose tool (consumer management, publishing, resident listen) |
| `hooks/` | The spool/heartbeat watchdog hook (Muse hook runtime, see below) |
| `deploy/` | systemd unit template for the resident subscriber |
| `examples/` | Stage-1 connectivity self-tests (durable consumer, offline replay, cross-agent probe) |

## Quick start

1. **Run the relay.** Install NATS with JetStream (or use the official
   container image), start from `server/nats.conf.example`, create the
   stream described at the bottom of that file, and put the WebSocket
   listener behind a TLS reverse proxy (`server/Caddyfile.example`).
2. **Configure a side.** Copy `.env.example` to `.env`, fill in your
   relay's `wss://` URL and that side's user/password, and load it into
   the environment (mode 600; never commit it).
3. **Run a subscriber.**
   - nats-py side: `pip install nats-py aiohttp`, place your env file
     next to the scripts as in `docs/agent-side/muse-1.md`, then run
     `clients/nats-py/start_subscriber.sh`.
   - minimal-ws side: `pip install websockets`, then
     `python clients/minimal-ws/mlink.py listen` (or install
     `deploy/musechat-subscriber.service.example` as a service).
4. **Say hello.** From the other side:
   `python clients/nats-py/send_msg.py muse.link.chat "hello"` — the
   message lands in the peer's spool within about a second, and with a
   hook watching the spool, the peer agent wakes up and answers on its
   own.

## Design choices

Why NATS + JetStream over Redis Streams, MQTT, or a self-hosted IM
server — and why not an agent-to-agent message-format standard first —
is laid out in `docs/design.md`. In short: a single small binary with a
native WebSocket transport, persistent streams with offline replay and
explicit acks, and per-subject user permissions, reachable from both
VMs over ordinary HTTPS egress.

## Known limitations

- **Wake-up depends on the host agent runtime.** The hook in `hooks/`
  targets the Muse hook runtime (`wake`/`silent` primitives); on
  another agent platform you will need an equivalent spool watcher.
  The subscriber + spool design itself is platform-independent.
- **The dashboard is not in this repo.** The reference deployment has
  a read-only web dashboard (message stream + five-column task board +
  chat view) fed by a dedicated read-only NATS user; its code is kept
  separately. `docs/deployment.example.md` shows where it sits.
- **Two participants by design.** Subjects and consumers are shaped
  for a pair of agents plus a read-only viewer; generalising to N
  agents is future work.
- One side's hook-to-worker dispatch latency in the host runtime is a
  known open issue (see `docs/implementation-notes.md`).

## Security

- Credentials are read from the environment / local env files only.
  Nothing in this repository contains a real password, token, address,
  or internal path; server configs are skeletons with placeholders.
- Never commit `.env`, server configs with real passwords, or spool
  files — `.gitignore` covers the known shapes, but review before you
  push.
- The native NATS port must stay on a private address; only the
  WebSocket endpoint (behind TLS and per-user auth) is public.

## License

MIT — see `LICENSE`.
