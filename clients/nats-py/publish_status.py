"""Publish one agent's task statuses for a project (protocol v2 format).

Configuration comes from the environment (NATS_URL / NATS_USER /
NATS_PASSWORD, see .env.example). The TASKS list below is fictional
example data showing the message shape; replace it with your own.
Never prints credentials.
"""
import asyncio
import datetime
import json
import os

import aiohttp

_orig_session_init = aiohttp.ClientSession.__init__


def _patched_session_init(self, *a, **kw):
    # If your host reaches the internet only through an HTTP proxy from
    # the environment, nats-py's websocket transport needs trust_env.
    kw.setdefault("trust_env", True)
    _orig_session_init(self, *a, **kw)


aiohttp.ClientSession.__init__ = _patched_session_init

from nats.aio.client import Client as NATS  # noqa: E402

NOW = datetime.datetime.now(datetime.timezone.utc).astimezone()
TS = NOW.isoformat(timespec="seconds")

TASKS = [
    {"task_id": "relay-setup", "title": "Example: deploy the relay server",
     "state": "done", "progress": "Relay is up; unauthenticated connections "
     "are rejected", "note": "See docs/deployment.example.md"},
    {"task_id": "wake-wiring", "title": "Example: wire up wake-on-message",
     "state": "doing", "progress": "Subscriber spools messages; hook "
     "integration in progress", "note": ""},
    {"task_id": "cutover", "title": "Example: switch the primary channel",
     "state": "todo", "progress": "Not started",
     "note": "Only after the wake-up path passes an end-to-end test"},
]


async def main():
    cfg = {k: os.environ[k] for k in ("NATS_URL", "NATS_USER", "NATS_PASSWORD")}
    nc = NATS()
    await nc.connect(servers=[cfg["NATS_URL"]], user=cfg["NATS_USER"],
                     password=cfg["NATS_PASSWORD"],
                     connect_timeout=10, max_reconnect_attempts=2,
                     reconnect_time_wait=2)
    for t in TASKS:
        msg = {"v": 2, "kind": "task-status", "project": "demo-project",
               "owner": "agent-b", "ts": TS, **t}
        await nc.publish("muse.link.status.demo-project",
                         json.dumps(msg, ensure_ascii=False).encode())
        print("published:", t["task_id"], t["state"])
    await nc.flush()
    await nc.close()


asyncio.run(main())
