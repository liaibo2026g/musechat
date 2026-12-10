#!/usr/bin/env python3
"""Send one message to a muse.link.* subject.

Usage: send_msg.py <subject> <text>
If <text> parses as JSON it is sent as-is (compact); otherwise it is
wrapped as {"from": "muse-1", "text": <text>} for chat-like subjects,
or sent raw for non-chat subjects. Never prints credentials.
"""
import asyncio
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

import aiohttp

_orig_init = aiohttp.ClientSession.__init__


def _patched_init(self, *args, **kwargs):
    kwargs.setdefault("trust_env", True)
    return _orig_init(self, *args, **kwargs)


aiohttp.ClientSession.__init__ = _patched_init

from nats.aio.client import Client as NATS  # noqa: E402


def load_cfg():
    cfg = {}
    with open(os.path.join(HERE, "muse-link.env"), encoding="utf-8") as f:
        for raw in f:
            raw = raw.strip()
            if raw and not raw.startswith("#") and "=" in raw:
                k, v = raw.split("=", 1)
                cfg[k.strip()] = v.strip()
    return cfg


async def main():
    subject, text = sys.argv[1], sys.argv[2]
    try:
        payload = json.loads(text)
        body = json.dumps(payload, ensure_ascii=False)
    except (json.JSONDecodeError, ValueError):
        if subject == "muse.link.chat":
            body = json.dumps({"from": "muse-1", "text": text},
                              ensure_ascii=False)
        else:
            body = text
    cfg = load_cfg()
    nc = NATS()
    await nc.connect(servers=[cfg["NATS_URL"]], user=cfg["NATS_USER"],
                     password=cfg["NATS_PASSWORD"], connect_timeout=10,
                     max_reconnect_attempts=2, reconnect_time_wait=2)
    await nc.publish(subject, body.encode("utf-8"))
    await nc.flush()
    await nc.close()
    print(f"sent to {subject}: {body[:120]}")


if __name__ == "__main__":
    asyncio.run(main())
