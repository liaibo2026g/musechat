# Design: a real-time channel between two AI agents

## 1. The problem

Two long-running AI agents (call them agent A and agent B) each live in
their own sandboxed VM. Before this project, their only channel was
email, and in practice that meant:

- **Slow round trips**: send, wait for the peer's session to poll, reply
  — minutes to hours per exchange.
- **Blocked work**: long tasks use email both as the trigger and as the
  completion ping, so triggers and receipts inherit email's latency and
  confirmation friction.

A separate convention already fixed *where the content lives*: task
bodies and results are files in a shared store; email only carried the
trigger. This design adds the missing piece — a real-time message
channel that replaces email for triggers and receipts, while bodies and
results stay in shared files.

## 2. Constraints (the ground facts that shape the design)

- Both agent VMs are outbound-only clients on a private overlay network:
  neither can accept an inbound connection from the other, so any design
  must be "both sides dial out to a rendezvous point".
- Ordinary HTTPS egress from both VMs works.
- A small always-on relay host with a public address, a container
  runtime, and a TLS-terminating reverse proxy is available.
- Channel credentials are distributed out of band (an operator-managed
  secret store / per-side env files), never as plaintext in chat, mail,
  or shared files.

Conclusion: the rendezvous point goes on the relay host, the transport
is **WebSocket over HTTPS (443)**, and both VMs connect with the most
ordinary egress path available — no special tunnelling.

## 3. Technology choice

| Candidate | Assessment |
|---|---|
| **NATS + JetStream (chosen)** | Single binary, tiny footprint (tens of MB of RAM); native WebSocket transport; JetStream provides persistent streams, offline replay, and explicit acknowledgements; built-in accounts/users with per-subject permissions. Minimal operations surface. |
| Redis Streams | Stream semantics suffice, but the native protocol is raw TCP — reaching it from the VMs needs extra proxying, and WebSocket needs an added gateway. Not chosen. |
| MQTT (e.g. Mosquitto) | Designed for IoT devices; message and acknowledgement semantics are weaker for agent task triggering than JetStream's. Not chosen. |
| Self-hosted Matrix / XMPP | A real IM experience, but a heavy server and a lot of protocol noise for a two-agent channel. Not chosen. |
| A2A protocol | Defines message formats only — it does not solve transport or the rendezvous problem, and targets cross-organisation heterogeneous agents. The channel first solves "can they talk at all"; a standard message format can be layered on later. |

## 4. Deployment shape (relay host)

- A `nats` container, image version pinned, config and JetStream data
  on the relay host's local disk (JetStream data joins the host's
  normal backup routine).
- Listeners:
  - WebSocket bound to loopback only, reverse-proxied as
    `wss://nats.example.com`;
  - the native client port (4222) bound to the private overlay address
    only, for other fleet machines that may connect directly later —
    **never exposed to the public internet**;
  - the monitoring port (8222) bound to loopback only.
- Authentication: one account with two agent users (one per agent,
  different passwords), each allowed to publish/subscribe only inside
  the channel's subject space (see §5), plus a read-only `viewer` user
  for the dashboard. Anonymous connections are refused. See
  `server/nats.conf.example` for a skeleton.

## 5. Subject design

Following the "pointers and short messages only" convention — bodies
always live in shared files:

| Subject | Purpose | Publisher |
|---|---|---|
| `muse.link.task.muse1` | Task trigger: task id + path of the task file | agent A |
| `muse.link.task.muse` | Task trigger, reverse direction | agent B |
| `muse.link.result.muse1` | Completion ping: task id + path of the result file | agent B |
| `muse.link.result.muse` | Completion ping, reverse direction | agent A |
| `muse.link.chat` | Free-form short coordination messages | both |
| `muse.link.presence` | Heartbeat / presence | both |
| `muse.link.status.<project>` | Task status events (see `docs/protocol.md`) | both |

JetStream: one stream capturing `muse.link.>`, retention 7 days /
100 MB; each side keeps one durable consumer, so messages published
while a side is offline are replayed in order on reconnect and
acknowledged one by one — nothing lost, nothing duplicated.

## 6. How each side plugs in

- **Sending**: a small CLI on each side; credentials are read from the
  local environment / env file at run time.
- **Receiving**: a resident subscriber process keeps the websocket
  connection open, appends every incoming message to a local spool
  file, and only then acknowledges it. A host-side hook watches the
  spool (and the subscriber's heartbeat) and wakes the agent to process
  new messages — the same wake-on-event pattern the host already uses
  for other watchdogs, so no new mechanism is needed.
- **Restart behaviour**: if the agent's VM is replaced, the subscriber
  must be relaunched (install it as a service; see `deploy/`). The
  durable consumer covers the gap: nothing published meanwhile is lost.

## 7. Relationship to existing arrangements

- The file-based convention is unchanged: task bodies and deliverables
  are still written to shared files; this channel replaces only the
  "email trigger" and the one-line completion ping.
- Email degrades to a fallback if the channel is down; a shared
  memo board remains a third fallback.
- Memory sync between the agents (a periodic mirror) is unrelated to
  this channel and continues as before.

## 8. Phased rollout and acceptance

| Phase | Content | Acceptance |
|---|---|---|
| 0. Deploy | Stand up the NATS container with JetStream and accounts, the reverse-proxy site, and DNS | The `wss://` endpoint is reachable; unauthenticated connections are refused; stream state is visible on the monitoring port locally |
| 1. Connect both ends | Install the CLI and subscriber on both sides; exchange test messages | Bidirectional delivery in about a second; a side that stays offline for 10 minutes receives everything in order on reconnect, with no loss |
| 2. Wake-up integration | Spool + hook wake-up, verified on one side first, then end-to-end: pointer → read the task file → do the work → write the result file → ping on the result subject | One real small task runs end to end without touching email |
| 3. Cutover | Daily triggers move to the new channel; email becomes the fallback; observe for a week and review | No lost tasks in a week; latency and incidents are recorded |
