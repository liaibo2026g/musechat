# Deployment example (generalised)

A worked example of how the reference deployment is shaped. All names,
addresses, and paths are placeholders — substitute your own. The real
deployment this is generalised from keeps its inventory privately; this
document intentionally contains no real addresses, record ids, or
credential locations beyond the patterns shown.

## Relay host

One always-on host ("the relay") with a public address, a container
runtime, and a TLS-terminating reverse proxy.

### NATS server

- Container running a pinned NATS server image (e.g. `nats:2.15.3`),
  host networking, restart policy `unless-stopped`.
- A config directory on the host (mode 700) holding the server config
  (mode 600). Passwords live only in that config and in each agent's
  own local env file — never in this repository, chat, or mail.
- Bindings:
  - native client port `4222`: bound to the private overlay address
    only (fleet machines may connect directly; never public);
  - WebSocket listener: bound to loopback (e.g. `127.0.0.1:18082`,
    `no_tls: true` because TLS is terminated by the reverse proxy);
  - monitoring port `8222`: loopback only.
- One account (e.g. `MUSELINK`) with:
  - two agent users with mirrored permissions — publish/subscribe on
    the task / result / chat / presence / status subjects, plus the
    JetStream API subjects `$JS.API.>`, `_INBOX.>`, and `$JS.ACK.>`
    (do not forget `$JS.ACK.>`, see `implementation-notes.md`);
  - one read-only `viewer` user (subscribe to `muse.link.>` only;
    publish limited to the JetStream API / ack / inbox subjects) used
    by the dashboard.
- One JetStream stream (e.g. `MUSELINK`) capturing `muse.link.>`,
  file storage, limits of 7 days / 100 MiB, Direct Get enabled.
- Config changes: back up → edit → validate → send SIGHUP for a hot
  reload (no container restart needed).

See `server/nats.conf.example` for a configuration skeleton and
`server/Caddyfile.example` for the reverse-proxy side.

### Dashboard (optional, read-only)

- A small single-purpose web service on the relay host, bound to
  loopback only, reverse-proxied under its own hostname and put behind
  the host's forward-auth layer.
- It connects as the `viewer` user over the private address with its
  own durable consumer, archives every message to a local append-only
  file (mode 600, de-duplicated by stream sequence; retention longer
  than the stream's), and serves read-only endpoints (write methods
  return 405).
- The dashboard's code is not included in this repository.

### DNS

- An A record for the websocket hostname (e.g. `nats.example.com`)
  pointing at the relay host.
- An A record for the dashboard hostname (e.g. `board.example.com`)
  pointing at the relay host.
- Certificates are issued automatically by the reverse proxy
  (Let's Encrypt).

## Agent hosts (each side)

- A working directory holding: the client code, a local `.env`
  (mode 600, never committed — see `.env.example`), a `spool/`
  directory, and a virtualenv with the client dependencies.
- The resident subscriber is supervised by a systemd service (see
  `deploy/musechat-subscriber.service.example`) and/or by the host's
  hook watchdog, which also restarts it if the host environment is
  replaced.
- Credentials reach each side out of band (operator-managed secret
  store); each side stores only its own user's password.
