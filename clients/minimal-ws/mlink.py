#!/usr/bin/env python3
"""muse-link client utilities (main Muse side).

Subcommands:
  recreate-consumer           delete + recreate durable `muse` (5 filters)
  publish-status PROJECT TASK_ID STATE TITLE PROGRESS NOTE
                              publish a v1 task-status message
  listen                      resident consumer: spool every message to
                              spool/YYYY-MM-DD.jsonl, ack after write,
                              reconnect with backoff (for systemd)

Reuses the minimal ws NATS client from stage1_client.py.
Server URL and password come from the environment (NATS_URL /
NATS_PASSWORD, see .env.example).
"""
import asyncio
import json
import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import websockets
from stage1_client import NatsWs, fetch_password, STREAM, CONSUMER

URL = os.environ.get("NATS_URL", "wss://nats.example.com")
DELIVER = "_INBOX.muse.deliver"
FILTERS = ["muse.link.task.muse", "muse.link.result.muse1",
           "muse.link.chat", "muse.link.presence", "muse.link.status.>"]
BASE = os.path.dirname(os.path.abspath(__file__))
SPOOL = os.path.join(BASE, "spool")


async def connect(pw):
    ws = await websockets.connect(URL, proxy=True, max_size=None,
                                  ping_interval=None, open_timeout=60)
    nc = NatsWs(ws)
    task = asyncio.create_task(nc.reader())
    await asyncio.sleep(0.5)
    connect = {"verbose": False, "pedantic": False, "user": os.environ.get("NATS_USER", "muse"),
               "pass": pw, "name": "muse-mlink", "lang": "py-min",
               "version": "0.1", "protocol": 1, "headers": True}
    await nc.send_raw(b"CONNECT " + json.dumps(connect).encode()
                      + b"\r\nPING\r\n")
    await asyncio.sleep(0.5)
    if nc.closed:
        raise RuntimeError("connection closed after CONNECT")
    return ws, nc, task


async def recreate_consumer(nc):
    await nc.sub_handler(DELIVER)
    await nc.request(f"$JS.API.CONSUMER.DELETE.{STREAM}.{CONSUMER}",
                     b"", timeout=10)
    cfg = {"stream_name": STREAM,
           "config": {"name": CONSUMER, "durable_name": CONSUMER,
                      "deliver_subject": DELIVER,
                      "deliver_policy": "all", "ack_policy": "explicit",
                      "filter_subjects": FILTERS,
                      "ack_wait": 30_000_000_000, "max_deliver": -1}}
    _, payload = await nc.request(
        f"$JS.API.CONSUMER.CREATE.{STREAM}.{CONSUMER}",
        json.dumps(cfg).encode())
    resp = json.loads(payload)
    if "error" in resp:
        raise RuntimeError(f"consumer create failed: {resp['error']}")
    return resp


async def cmd_recreate(pw):
    ws, nc, task = await connect(pw)
    resp = await recreate_consumer(nc)
    cfg = resp.get("config", {})
    print("consumer recreated; filters:", cfg.get("filter_subjects"))
    task.cancel()
    await ws.close()


async def cmd_publish_status(pw, argv):
    project, task_id, state, title, progress, note = argv
    ws, nc, task = await connect(pw)
    # Status format v2 (muse-1's board projection): states are
    # backlog|todo|doing|in_review|done; blocked is a boolean flag.
    blocked = state == "blocked"
    if blocked:
        state = "doing"
    msg = {"v": 2, "kind": "task-status", "project": project,
           "task_id": task_id, "title": title, "state": state,
           "progress": progress, "owner": "muse", "assignee": "muse",
           "blocked": blocked, "blocked_by": [], "urgency": "normal",
           "checklist": [],
           "execution": {"mode": "", "agent_id": "", "report": "", "host": ""},
           "ask": None, "result": None, "archived": False,
           "note": note,
           "ts": datetime.now(timezone.utc).astimezone().isoformat()}
    _, payload = await nc.request(f"muse.link.status.{project}",
                                  json.dumps(msg, ensure_ascii=False)
                                  .encode())
    ack = json.loads(payload)
    if "error" in ack:
        raise RuntimeError(f"publish failed: {ack['error']}")
    print("published:", json.dumps(msg, ensure_ascii=False))
    task.cancel()
    await ws.close()


HEARTBEAT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                         "heartbeat.txt")


def spool_line(subject, payload, seq=None):
    os.makedirs(SPOOL, exist_ok=True)
    now = datetime.now(timezone.utc).astimezone()
    rec = {"recv_ts": now.isoformat(), "subject": subject, "seq": seq,
           "payload": payload.decode(errors="replace")}
    path = os.path.join(SPOOL, now.strftime("%Y-%m-%d") + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return path


async def listen_once(pw):
    ws, nc, task = await connect(pw)
    await nc.sub_handler(DELIVER)
    _, payload = await nc.request(
        f"$JS.API.CONSUMER.INFO.{STREAM}.{CONSUMER}", b"")
    info = json.loads(payload)
    if "error" in info:
        raise RuntimeError(f"consumer missing: {info['error']}")

    async def on_msg(subject, reply, payload):
        seq = None
        if reply and reply.startswith("$JS.ACK."):
            try:
                seq = int(reply.split(".")[5])
            except (IndexError, ValueError):
                seq = None
        spool_line(subject, payload, seq)
        if reply:
            await nc.pub(reply, b"+ACK")
        print(f"spooled {subject}", flush=True)

    async def heartbeat():
        while not nc.closed:
            try:
                with open(HEARTBEAT, "w") as f:
                    f.write(str(int(datetime.now(timezone.utc).timestamp())))
            except OSError:
                pass
            await asyncio.sleep(30)

    nc.msg_handler = on_msg
    hb = asyncio.create_task(heartbeat())
    print("listening", flush=True)
    try:
        while not nc.closed:
            await asyncio.sleep(5)
    finally:
        hb.cancel()
    raise RuntimeError("connection closed")


async def cmd_listen(pw):
    backoff = 5
    while True:
        try:
            await listen_once(pw)
        except Exception as e:
            print(f"listen error: {type(e).__name__}: {e}; "
                  f"retry in {backoff}s", flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)


async def cmd_publish(pw, subject, text):
    ws, nc, task = await connect(pw)
    _, payload = await nc.request(subject, text.encode())
    ack = json.loads(payload)
    if "error" in ack:
        raise RuntimeError(f"publish failed: {ack['error']}")
    print("published to", subject)
    task.cancel()
    await ws.close()


def main():
    pw = fetch_password()
    cmd = sys.argv[1]
    if cmd == "recreate-consumer":
        asyncio.run(cmd_recreate(pw))
    elif cmd == "publish-status":
        asyncio.run(cmd_publish_status(pw, sys.argv[2:8]))
    elif cmd == "publish":
        asyncio.run(cmd_publish(pw, sys.argv[2], sys.argv[3]))
    elif cmd == "listen":
        asyncio.run(cmd_listen(pw))
    else:
        print("unknown subcommand", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
