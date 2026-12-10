#!/usr/bin/env python3
"""muse-link resident subscriber (muse-1 side, stage 2).

Keeps a durable pull-consumer binding on stream MUSELINK, appends every
incoming message to spool/inbox.jsonl (fsync before ack), and touches
spool/heartbeat each loop. Reconnects forever with backoff; the
muse-link-watch hook supervises liveness from outside.
Never prints credentials.
"""
import asyncio
import base64
import datetime
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SPOOL = os.path.join(HERE, "spool")
INBOX = os.path.join(SPOOL, "inbox.jsonl")
HEARTBEAT = os.path.join(SPOOL, "heartbeat")
LOG = os.path.join(SPOOL, "subscriber.log")

# This VM reaches the internet only through the runtime HTTP proxy;
# nats-py's websocket transport must honour proxy env vars.
import aiohttp

_orig_init = aiohttp.ClientSession.__init__


def _patched_init(self, *args, **kwargs):
    kwargs.setdefault("trust_env", True)
    return _orig_init(self, *args, **kwargs)


aiohttp.ClientSession.__init__ = _patched_init

from nats.aio.client import Client as NATS  # noqa: E402


def log(msg):
    line = f"{datetime.datetime.now().isoformat(timespec='seconds')} {msg}"
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass
    print(line, flush=True)


def load_cfg():
    cfg = {}
    with open(os.path.join(HERE, "muse-link.env"), encoding="utf-8") as f:
        for raw in f:
            raw = raw.strip()
            if raw and not raw.startswith("#") and "=" in raw:
                k, v = raw.split("=", 1)
                cfg[k.strip()] = v.strip()
    return cfg


def spool_msg(msg):
    try:
        text = msg.data.decode("utf-8")
        payload, enc = text, "utf-8"
    except UnicodeDecodeError:
        payload, enc = base64.b64encode(msg.data).decode(), "base64"
    seq = None
    try:
        seq = msg.metadata.sequence.stream
    except Exception:
        pass
    rec = {
        "seq": seq,
        "subject": msg.subject,
        "payload": payload,
        "encoding": enc,
        "received_at": datetime.datetime.now(
            datetime.timezone(datetime.timedelta(hours=8))
        ).isoformat(timespec="seconds"),
    }
    with open(INBOX, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
    return seq


async def run_once(cfg):
    nc = NATS()
    await nc.connect(
        servers=[cfg["NATS_URL"]],
        user=cfg["NATS_USER"],
        password=cfg["NATS_PASSWORD"],
        connect_timeout=15,
        max_reconnect_attempts=-1,
        reconnect_time_wait=2,
    )
    js = nc.jetstream()
    ps = await js.pull_subscribe(
        "muse.link.chat", durable="muse-1", stream="MUSELINK"
    )
    log("connected; pull subscription bound to durable muse-1")
    while True:
        with open(HEARTBEAT, "w", encoding="utf-8") as f:
            f.write(str(int(time.time())))
        try:
            batch = await ps.fetch(10, timeout=20)
        except TimeoutError:
            continue
        for msg in batch:
            seq = spool_msg(msg)
            await msg.ack()
            log(f"spooled seq={seq} subject={msg.subject}")


async def main():
    os.makedirs(SPOOL, exist_ok=True)
    cfg = load_cfg()
    backoff = 2
    while True:
        try:
            await run_once(cfg)
            backoff = 2
        except Exception as exc:  # keep resident; hook supervises
            log(f"run_once failed: {type(exc).__name__}: {exc}; retry in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
