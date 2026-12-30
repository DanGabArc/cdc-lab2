"""One in-memory node in the lab cluster."""
import json
import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
from queue import SimpleQueue
from threading import Lock, Thread
from urllib.request import Request, urlopen

NODE_ID = os.environ["NODE_ID"]
PEERS = {addr.split(":")[0]: addr for addr in os.environ["PEERS"].split(",")}

lock = Lock()
outbox = {peer: SimpleQueue() for peer in PEERS}
received = {peer: 0 for peer in PEERS}
messages = []
lamport = 0
clock = Counter()
seen = Counter()
pending = []

store = {}
writes = Counter()


def send_loop(peer):
    url = f"http://{PEERS[peer]}/receive"
    for seq in count(1):
        event = outbox[peer].get()
        data = json.dumps({"from": NODE_ID, "seq": seq, **event}).encode()
        request = Request(url, data, {"Content-Type": "application/json"})
        # Finish this event before sending the next one on this channel.
        while True:
            try:
                with urlopen(request, timeout=1) as response:
                    if response.status == 200:
                        break
            except (OSError, HTTPException):
                pass
            time.sleep(0.1)


def broadcast(event):
    for queue in outbox.values():
        queue.put(event)


def say(text):
    global lamport
    lamport += 1
    clock[NODE_ID] += 1
    message = {"from": NODE_ID, "text": text, "lamport": lamport, "vc": dict(clock)}
    broadcast({"kind": "chat", "message": message, "seen": dict(seen)})
    messages.append(message)
    seen[NODE_ID] += 1
    deliver_ready()


def deliver_ready():
    global lamport
    while pending:
        for i, event in enumerate(pending):
            if all(seen[n] >= total for n, total in event["seen"].items()):
                break
        else:
            return
        message = pending.pop(i)["message"]
        lamport = max(lamport, message["lamport"]) + 1
        for node, value in message["vc"].items():
            clock[node] = max(clock[node], value)
        clock[NODE_ID] += 1
        messages.append(message)
        seen[message["from"]] += 1


def covers(vc, other):
    return all(vc.get(n, 0) >= value for n, value in other.items())


def merge(key, version):
    versions = store.get(key, [])
    vc = version["vc"]
    if any(covers(old["vc"], vc) for old in versions):
        return
    keep = [old for old in versions if not covers(vc, old["vc"])]
    store[key] = keep + [version]


def put(key, value, context):
    vc = context.copy()
    writes[key] = max(writes[key], vc.get(NODE_ID, 0)) + 1
    vc[NODE_ID] = writes[key]
    version = {"value": value, "vc": vc}
    merge(key, version)
    broadcast({"kind": "write", "key": key, "version": version})


def receive(event):
    sender = event["from"]
    if event["seq"] <= received[sender]:
        return
    if event["kind"] == "chat":
        pending.append(event)
        deliver_ready()
    elif event["kind"] == "write":
        merge(event["key"], event["version"])
    received[sender] = event["seq"]


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                log = messages.copy()
            return self.reply(200, {"messages": log})
        if self.path.startswith("/kv/"):
            with lock:
                versions = store.get(self.path[4:], [])
            return self.reply(200, {"versions": versions})
        self.reply(404, {})

    def do_POST(self):
        body = self.body()
        with lock:
            if self.path == "/say":
                say(body["text"])
            elif self.path == "/receive":
                receive(body)
            else:
                body = None
        self.reply(404 if body is None else 200, {})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {})
        body = self.body()
        with lock:
            put(self.path[4:], body["value"], body.get("context", {}))
        self.reply(200, {})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    pool = ThreadPoolExecutor(max_workers=16)

    def process_request(self, request, client_address):
        self.pool.submit(self.process_request_thread, request, client_address)


if __name__ == "__main__":
    for peer in PEERS:
        Thread(target=send_loop, args=(peer,), daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
