"""Stage-1 cross-test, muse-1 side.

1. Drain my durable: expect main Muse's 'stage1-muse-ready' on muse.link.chat.
2. Publish probe to muse.link.task.muse.
3. Wait (up to ~4 min) for his return message on muse.link.task.muse1.
Acks everything it consumes. Prints a JSON summary (no credentials).
"""
import asyncio, json, time
import aiohttp

_orig_session_init = aiohttp.ClientSession.__init__


def _patched_session_init(self, *a, **kw):
    kw.setdefault("trust_env", True)
    _orig_session_init(self, *a, **kw)


aiohttp.ClientSession.__init__ = _patched_session_init

from nats.aio.client import Client as NATS
from nats.js.errors import FetchTimeoutError

import os

def _load_cfg():
    cfg = dict(os.environ)
    if "NATS_URL" not in cfg:
        for cand in (os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                  "..", ".env"),
                     os.path.join(os.getcwd(), ".env")):
            try:
                with open(cand, encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line and not line.startswith("#") and "=" in line:
                            k, v = line.split("=", 1)
                            cfg.setdefault(k.strip(), v.strip())
                break
            except OSError:
                continue
    return cfg

cfg = _load_cfg()

results = {"ready_received": [], "probe_sent": None, "return_received": []}


async def fetch_up_to(ps, n, timeout_s):
    out, deadline = [], time.time() + timeout_s
    while len(out) < n and time.time() < deadline:
        try:
            batch = await ps.fetch(n - len(out),
                                   timeout=max(1, int(deadline - time.time())))
            out.extend(batch)
        except (FetchTimeoutError, TimeoutError, asyncio.TimeoutError):
            break
    return out


async def main():
    nc = NATS()
    await nc.connect(servers=[cfg["NATS_URL"]], user=cfg["NATS_USER"],
                     password=cfg["NATS_PASSWORD"], name="muse-1-crosstest",
                     connect_timeout=10, max_reconnect_attempts=2,
                     reconnect_time_wait=2)
    js = nc.jetstream()
    ps = await js.pull_subscribe("muse.link.chat", durable="muse-1",
                                 stream="MUSELINK")
    # 1. drain pending (his ready signal[s])
    msgs = await fetch_up_to(ps, 10, 8)
    for m in msgs:
        results["ready_received"].append((m.subject, m.data.decode()))
        await m.ack()
    # 2. probe to his task subject
    probe = f"stage1-probe-from-muse-1-{int(time.time())}"
    await nc.publish("muse.link.task.muse", probe.encode())
    await nc.flush()
    results["probe_sent"] = probe
    # 3. wait for his return on task.muse1 / chat
    deadline = time.time() + 240
    while time.time() < deadline and not results["return_received"]:
        msgs = await fetch_up_to(ps, 5, 15)
        for m in msgs:
            results["return_received"].append((m.subject, m.data.decode()))
            await m.ack()
    info = await js.consumer_info("MUSELINK", "muse-1")
    results["my_pending_after"] = info.num_pending
    await ps.unsubscribe()
    await nc.close()
    print(json.dumps(results, ensure_ascii=False, indent=1))


asyncio.run(main())
