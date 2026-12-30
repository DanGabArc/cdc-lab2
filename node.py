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
from uuid import uuid4

NODE_ID = os.environ["NODE_ID"]
PEERS = {addr.split(":")[0]: addr for addr in os.environ["PEERS"].split(",")}

lock = Lock()
outbox = {peer: SimpleQueue() for peer in PEERS}
last_seq = {peer: 0 for peer in PEERS}

messages = []
lamport = 0
clock = Counter()
seen = Counter()
pending = []

store = {}
writes = Counter()

balance = 1000
snapshots = {}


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


def covers(counts, required):
    return all(counts.get(n, 0) >= value for n, value in required.items())


def deliver_ready():
    global lamport
    while pending:
        for i, event in enumerate(pending):
            if covers(seen, event["seen"]):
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


def mark(sid, sender=None):
    if sid not in snapshots:
        snapshots[sid] = {
            "balance": balance,
            "in_flight": {peer: [] for peer in PEERS},
            "open": set(PEERS),
        }
        broadcast({"kind": "marker", "id": sid})
    if sender is not None:
        snapshots[sid]["open"].discard(sender)


def receive(event):
    global balance
    sender = event["from"]
    if event["seq"] <= last_seq[sender]:
        return
    if event["kind"] == "chat":
        pending.append(event)
        deliver_ready()
    elif event["kind"] == "write":
        merge(event["key"], event["version"])
    elif event["kind"] == "transfer":
        balance += event["amount"]
        for snapshot in snapshots.values():
            if sender in snapshot["open"]:
                snapshot["in_flight"][sender].append(event["amount"])
    elif event["kind"] == "marker":
        mark(event["id"], sender)
    last_seq[sender] = event["seq"]


def get(path):
    if path == "/health":
        return 200, {"node": NODE_ID}
    if path == "/log":
        return 200, {"messages": messages.copy()}
    if path.startswith("/kv/"):
        key = path.removeprefix("/kv/")
        return 200, {"versions": store.get(key, [])}
    if path == "/balance":
        return 200, {"balance": balance}
    if path.startswith("/snapshot/"):
        snapshot = snapshots.get(path.removeprefix("/snapshot/"))
        if snapshot is not None:
            return 200, {
                "done": not snapshot["open"],
                "balance": snapshot["balance"],
                "in_flight": {n: amounts.copy() for n, amounts in snapshot["in_flight"].items()},
            }
    return 404, {}


def post(path, body):
    global balance
    if path == "/say":
        if not isinstance(body.get("text"), str):
            return 400, {"error": "expected message text"}
        say(body["text"])
    elif path == "/receive":
        receive(body)
    elif path == "/transfer":
        peer, amount = body.get("to"), body.get("amount")
        if not isinstance(peer, str) or peer not in PEERS:
            return 400, {"error": "unknown peer"}
        if type(amount) is not int or amount <= 0:
            return 400, {"error": "expected a positive integer amount"}
        balance -= amount
        outbox[peer].put({"kind": "transfer", "amount": amount})
    elif path == "/snapshot":
        sid = uuid4().hex
        mark(sid)
        return 200, {"id": sid}
    else:
        return 404, {}
    return 200, {}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        try:
            size = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(size) if size else b"{}")
            if isinstance(body, dict):
                return body
        except ValueError:
            pass
        self.reply(400, {"error": "expected a JSON object"})

    def do_GET(self):
        with lock:
            status, answer = get(self.path)
        self.reply(status, answer)

    def do_POST(self):
        body = self.body()
        if body is None:
            return
        with lock:
            status, answer = post(self.path, body)
        self.reply(status, answer)

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {})
        body = self.body()
        if body is None:
            return
        context = body.get("context", {})
        if "value" not in body or not isinstance(context, dict):
            return self.reply(400, {"error": "expected a value and a context object"})
        if any(type(n) is not int or n < 0 for n in context.values()):
            return self.reply(400, {"error": "invalid version counter"})
        key = self.path.removeprefix("/kv/")
        with lock:
            put(key, body["value"], context)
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
