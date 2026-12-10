"""Stage-1 self-test for muse-1's NATS side (wss, durable pull consumer,
offline replay). Reads credentials from muse-link.env (never prints it).

Phases:
  A  ensure durable pull consumer 'muse-1' (multi-filter), drain leftovers
  B  offline replay: publish 3 to muse.link.chat while unsubscribed,
     rebind durable, expect the 3 in order, ack
  C  latency: publish 1 to chat, time until a fetch returns it
"""
import asyncio, json, time
import aiohttp

# Local egress quirk: this VM has no direct outbound; all traffic must use
# the runtime HTTP proxy from env. nats-py's WebSocketTransport builds
# aiohttp.ClientSession() without trust_env, so force env-proxy use.
_orig_session_init = aiohttp.ClientSession.__init__


def _patched_session_init(self, *a, **kw):
    kw.setdefault("trust_env", True)
    _orig_session_init(self, *a, **kw)


aiohttp.ClientSession.__init__ = _patched_session_init

from nats.aio.client import Client as NATS
from nats.js.api import ConsumerConfig, AckPolicy, DeliverPolicy
from nats.js.errors import FetchTimeoutError, NotFoundError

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

FILTERS = ["muse.link.task.muse1", "muse.link.result.muse",
           "muse.link.chat", "muse.link.presence"]
results = {}


async def connect():
    nc = NATS()
    await nc.connect(servers=[cfg["NATS_URL"]], user=cfg["NATS_USER"],
                     password=cfg["NATS_PASSWORD"], name="muse-1-stage1-test",
                     connect_timeout=10, max_reconnect_attempts=2,
                     reconnect_time_wait=2)
    return nc


async def fetch_up_to(ps, n, timeout_s):
    out, deadline = [], time.time() + timeout_s
    while len(out) < n and time.time() < deadline:
        try:
            batch = await ps.fetch(n - len(out),
                                   timeout=max(1, deadline - time.time()))
            out.extend(batch)
        except (FetchTimeoutError, TimeoutError, asyncio.TimeoutError):
            break
    return out


async def main():
    # ---- Phase A: durable pull consumer + drain stage-0 leftovers
    nc = await connect()
    js = nc.jetstream()
    try:
        info = await js.consumer_info("MUSELINK", "muse-1")
        results["consumer"] = "already existed"
        results["consumer_pending_before"] = info.num_pending
    except NotFoundError:
        await js.add_consumer("MUSELINK", config=ConsumerConfig(
            durable_name="muse-1", filter_subjects=FILTERS,
            ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.ALL))
        results["consumer"] = "created"
    ps = await js.pull_subscribe("muse.link.chat", durable="muse-1",
                                 stream="MUSELINK")
    msgs = await fetch_up_to(ps, 10, 6)
    got_a = []
    for m in msgs:
        got_a.append((m.subject, m.data.decode()))
        await m.ack()
    results["phaseA_received"] = got_a
    await ps.unsubscribe()
    await nc.close()

    # ---- Phase B: offline replay
    nc = await connect()
    payloads = [f"stage1-replay-{i}-{int(time.time())}" for i in (1, 2, 3)]
    for p in payloads:
        await nc.publish("muse.link.chat", p.encode())
    await nc.flush()
    await nc.close()
    await asyncio.sleep(1)

    nc = await connect()
    js = nc.jetstream()
    ps = await js.pull_subscribe("muse.link.chat", durable="muse-1",
                                 stream="MUSELINK")
    msgs = await fetch_up_to(ps, 3, 12)
    got_b = []
    for m in msgs:
        got_b.append(m.data.decode())
        await m.ack()
    results["phaseB_expected"] = payloads
    results["phaseB_received"] = got_b
    results["phaseB_in_order"] = got_b == payloads

    # ---- Phase C: latency (publish -> fetch roundtrip)
    t0 = time.time()
    await nc.publish("muse.link.chat", b"stage1-latency-probe")
    await nc.flush()
    msgs = await fetch_up_to(ps, 1, 10)
    if msgs:
        results["phaseC_latency_ms"] = round((time.time() - t0) * 1000)
        await msgs[0].ack()
    else:
        results["phaseC_latency_ms"] = "timeout"
    info = await js.consumer_info("MUSELINK", "muse-1")
    results["consumer_pending_after"] = info.num_pending
    results["consumer_delivered_seq"] = info.delivered.stream_seq
    await ps.unsubscribe()
    await nc.close()
    print(json.dumps(results, ensure_ascii=False, indent=1))


asyncio.run(main())
