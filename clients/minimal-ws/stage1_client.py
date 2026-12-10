#!/usr/bin/env python3
"""Minimal NATS-over-WebSocket client (agent-a side).

Speaks just enough of the NATS protocol over a websocket to create a
durable JetStream consumer, publish a ready signal, and answer a probe
from the peer agent. Useful as a dependency-light reference client.

Configuration comes from the environment (see .env.example):
  NATS_URL       websocket endpoint, default wss://nats.example.com
  NATS_USER      this agent's user name, default "muse"
  NATS_PASSWORD  this agent's password (required; never printed or
                 written to disk by this program)
"""
import asyncio
import json
import os
import sys
import time

import websockets

URL = os.environ.get("NATS_URL", "wss://nats.example.com")
USER = os.environ.get("NATS_USER", "muse")
STREAM = "MUSELINK"
CONSUMER = "muse"
FILTERS = ["muse.link.task.muse", "muse.link.result.muse1",
           "muse.link.chat", "muse.link.presence",
           "muse.link.status.>"]  # task-status feed for the dashboard
WAIT_SECONDS = 1500


def fetch_password() -> str:
    """Return the NATS password from the NATS_PASSWORD env variable."""
    pw = os.environ.get("NATS_PASSWORD")
    if not pw:
        raise RuntimeError(
            "NATS_PASSWORD is not set; copy .env.example to .env, fill in "
            "your credentials, and load it into the environment first")
    return pw


class NatsWs:
    def __init__(self, ws):
        self.ws = ws
        self.buf = b""
        self.inbox_counter = 0
        self.sid_counter = 0
        self.waiters = {}      # sid -> asyncio.Future (single reply)
        self.handler_sids = set()
        self.msg_handler = None  # async fn(subject, reply, payload)
        self.closed = False

    def new_inbox(self):
        self.inbox_counter += 1
        return f"_INBOX.muse.{self.inbox_counter}"

    async def sub(self, subject):
        self.sid_counter += 1
        sid = self.sid_counter
        await self.send_raw(f"SUB {subject} {sid}\r\n".encode())
        return sid

    async def sub_handler(self, subject):
        sid = await self.sub(subject)
        self.handler_sids.add(sid)
        return sid

    async def send_raw(self, data: bytes):
        await self.ws.send(data)

    async def pub(self, subject, payload: bytes, reply=None):
        line = f"PUB {subject} "
        if reply:
            line += f"{reply} "
        line += f"{len(payload)}\r\n"
        await self.send_raw(line.encode() + payload + b"\r\n")

    async def request(self, subject, payload: bytes, timeout=20):
        inbox = self.new_inbox()
        sid = await self.sub(inbox)
        fut = asyncio.get_running_loop().create_future()
        self.waiters[sid] = fut
        await self.pub(subject, payload, reply=inbox)
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self.waiters.pop(sid, None)
            await self.send_raw(f"UNSUB {sid}\r\n".encode())

    async def reader(self):
        try:
            async for chunk in self.ws:
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                self.buf += chunk
                await self.drain()
        except Exception as e:
            print(f"reader ended: {type(e).__name__}", flush=True)
        finally:
            self.closed = True

    async def drain(self):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx < 0:
                return
            line = self.buf[:idx]
            if line.startswith(b"MSG "):
                parts = line.split(b" ")
                # MSG subject sid [reply] size  |  HMSG with headers
                if parts[0] == b"HMSG":
                    # HMSG subject sid [reply] hdr_len total_len
                    subject = parts[1].decode()
                    sid = int(parts[2])
                    if len(parts) == 6:
                        reply = parts[3].decode()
                        hdr = int(parts[4]); total = int(parts[5])
                    else:
                        reply = None
                        hdr = int(parts[3]); total = int(parts[4])
                    need = idx + 2 + total + 2
                    if len(self.buf) < need:
                        return
                    raw = self.buf[idx + 2: idx + 2 + total]
                    payload = raw[hdr:]
                    self.buf = self.buf[need:]
                    await self.dispatch(subject, sid, reply, payload)
                    continue
                subject = parts[1].decode()
                sid = int(parts[2])
                if len(parts) == 5:
                    reply = parts[3].decode(); size = int(parts[4])
                else:
                    reply = None; size = int(parts[3])
                need = idx + 2 + size + 2
                if len(self.buf) < need:
                    return
                payload = self.buf[idx + 2: idx + 2 + size]
                self.buf = self.buf[need:]
                await self.dispatch(subject, sid, reply, payload)
                continue
            # control line
            self.buf = self.buf[idx + 2:]
            if line.startswith(b"PING"):
                await self.send_raw(b"PONG\r\n")
            elif line.startswith(b"INFO"):
                pass
            elif line.startswith(b"-ERR"):
                print("server error:", line.decode(errors="replace"), flush=True)
            # +OK / PONG ignored

    async def dispatch(self, subject, sid, reply, payload):
        fut = self.waiters.get(sid)
        if fut is not None and not fut.done():
            fut.set_result((reply, payload))
            return
        if sid in self.handler_sids and self.msg_handler:
            await self.msg_handler(subject, reply, payload)


async def main():
    pw = fetch_password()
    print("password loaded from environment", flush=True)
    ws = await websockets.connect(URL, proxy=True, max_size=None,
                                  ping_interval=None, open_timeout=60)
    nc = NatsWs(ws)
    reader_task = asyncio.create_task(nc.reader())
    await asyncio.sleep(0.5)  # let INFO arrive
    connect = {"verbose": False, "pedantic": False, "user": USER,
               "pass": pw, "name": "muse-stage1", "lang": "py-min",
               "version": "0.1", "protocol": 1, "headers": True}
    await nc.send_raw(b"CONNECT " + json.dumps(connect).encode() + b"\r\nPING\r\n")
    await asyncio.sleep(0.5)
    if nc.closed:
        print("connection closed after CONNECT (auth failed?)", flush=True)
        return 1
    print("connected and authenticated", flush=True)

    listen_only = "listen" in sys.argv
    deliver = "_INBOX.muse.deliver"
    await nc.sub_handler(deliver)
    if listen_only:
        _, payload0 = await nc.request(
            f"$JS.API.CONSUMER.INFO.{STREAM}.{CONSUMER}", b"")
        info = json.loads(payload0)
        if "error" in info:
            print("consumer missing in listen mode:", info["error"],
                  flush=True)
            return 1
        print("consumer exists (listen mode)", flush=True)
        cfg = None
    else:
        cfg = {"stream_name": STREAM,
           "config": {"name": CONSUMER, "durable_name": CONSUMER,
                      "deliver_subject": deliver,
                      "deliver_policy": "all", "ack_policy": "explicit",
                      "filter_subjects": FILTERS,
                      "ack_wait": 30_000_000_000, "max_deliver": -1}}
    if not listen_only:
        # recreate cleanly so the fixed deliver subject is the bound one
        await nc.request(f"$JS.API.CONSUMER.DELETE.{STREAM}.{CONSUMER}",
                         b"", timeout=10)
        _, payload = await nc.request(
            f"$JS.API.CONSUMER.CREATE.{STREAM}.{CONSUMER}",
            json.dumps(cfg).encode())
        resp = json.loads(payload)
        if "error" in resp:
            print("consumer create failed:", resp["error"], flush=True)
            return 1
        print("durable consumer created", flush=True)

    state = {"probe": None}

    async def on_msg(subject, reply, payload):
        text = payload.decode(errors="replace")
        print(f"MSG {subject}: {text[:200]}", flush=True)
        if reply:
            await nc.pub(reply, b"+ACK")
        if subject == "muse.link.task.muse" and state["probe"] is None:
            state["probe"] = (reply, text)

    nc.msg_handler = on_msg

    if not listen_only:
        # publish ready via JetStream (wait for pub ack)
        _, payload = await nc.request("muse.link.chat",
                                      b"stage1-muse-ready")
        ack = json.loads(payload)
        if "error" in ack:
            print("publish ready failed:", ack["error"], flush=True)
            return 1
        print("stage1-muse-ready published to muse.link.chat", flush=True)

    deadline = time.time() + WAIT_SECONDS
    while time.time() < deadline:
        if state["probe"] is not None:
            reply, text = state["probe"]
            if reply:
                await nc.pub(reply, b"+ACK")
                print("probe acked", flush=True)
            _, payload = await nc.request(
                "muse.link.task.muse1",
                json.dumps({"from": "muse", "kind": "stage1-probe-reply",
                            "received": text[:500]}).encode())
            ack = json.loads(payload)
            if "error" in ack:
                print("probe reply publish failed:", ack["error"], flush=True)
                return 1
            print("probe reply published to muse.link.task.muse1; "
                  "two-way stage1 link OK", flush=True)
            reader_task.cancel()
            await ws.close()
            return 0
        if nc.closed:
            print("connection closed while waiting", flush=True)
            return 1
        await asyncio.sleep(2)
    print("timed out waiting for muse-1 probe (ready was published and "
          "consumer exists; probe may arrive later)", flush=True)
    reader_task.cancel()
    await ws.close()
    return 2


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
