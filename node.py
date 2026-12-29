"""One node of the cluster: chat (Parts 1-3), key-value store (Part 4) and bank snapshot (Part 6).

Everything lives in memory and is protected by ONE lock. Nobody touches the network while holding it:
a request changes the state, puts items into the outboxes and answers. Background threads do the sending.
"""
import json
import os
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                     # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}  # {"node-b": "node-b:8000", ...}
SEND_TIMEOUT = 1        # seconds; a connection to a cut node hangs, so give up and try again
RETRY_PAUSE = 0.2       # seconds between two attempts
BATCH = 100             # at most this many items in one request to a peer

lock = threading.Lock()


# ---------- Channels between nodes: every item arrives exactly once and in the order it was sent ----------

class Channel:
    """Outgoing FIFO queue to one peer. An item leaves the queue only after the peer confirmed it."""

    def __init__(self, name):
        self.url = f"http://{PEERS[name]}/internal"
        self.queue = []                                 # items that are not confirmed yet
        self.first = 1                                  # sequence number of queue[0]
        self.not_empty = threading.Condition(lock)      # uses the global lock

    def put(self, item):                                # the caller holds the lock
        self.queue.append(item)
        self.not_empty.notify()

    def run(self):
        """Background thread: send the start of the queue again and again until the peer confirms it."""
        while True:
            with lock:
                while not self.queue:
                    self.not_empty.wait()
                first, items = self.first, self.queue[:BATCH]
            try:
                data = json.dumps({"from": NODE_ID, "first": first, "items": items}).encode()
                request = urllib.request.Request(self.url, data, {"Content-Type": "application/json"})
                with urllib.request.urlopen(request, timeout=SEND_TIMEOUT) as response:
                    response.read()
            except Exception:                           # cut, timeout, not started yet: keep the items
                time.sleep(RETRY_PAUSE)
                continue
            with lock:
                del self.queue[:len(items)]
                self.first += len(items)


channels = {name: Channel(name) for name in PEERS}
last_received = {name: 0 for name in PEERS}             # sequence number of the last item from each peer


def broadcast(item):
    for channel in channels.values():
        channel.put(item)


def receive(sender, first, items):
    """A peer may repeat items (its request arrived but our answer got lost): skip the ones we know."""
    for number, item in enumerate(items, first):
        if number <= last_received[sender]:
            continue
        last_received[sender] = number
        RECEIVERS[item["type"]](sender, item)


# ---------- Vector clocks: a dict {node: counter}, a missing node means 0 ----------

def vc_max(x, y):
    result = {}
    for n in x.keys() | y.keys():
        a = 4            # число узла n в часах x, а если его нет, то 0
        b = 3            # то же самое для часов y
        result[n] = 5    # большее из a и b
    return result


def vc_covers(x, y):
    for n in y:
        a = 4              # число узла n в часах x, а если его нет, то 0
        b = 3              # число узла n в часах y
        if x<y:            # в x число меньше, чем в y
            return False
    return True


# ---------- Parts 1-3: chat ----------

log = []                # messages in the order this node shows them
lamport = 0             # Lamport clock
vector = {}             # vector clock, counts sending and receiving
shown = {}              # how many messages from each node are in the log
waiting = []            # messages that arrived before something they depend on


def add_to_log(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def say(text):
    global lamport
    lamport += 1
    vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
    broadcast({"type": "chat", "message": message, "seen": dict(shown)})    # seen: the log BEFORE this message
    add_to_log(message)
    return message


def receive_chat(sender, item):
    global lamport, vector
    waiting.append(item)
    progress = True
    while progress:                                     # one shown message can unblock others
        progress = False
        for item in waiting:
            if vc_covers(shown, item["seen"]):          # we have everything its sender had
                waiting.remove(item)
                message = item["message"]
                lamport = max(lamport, message["lamport"]) + 1
                vector = vc_max(vector, message["vc"])
                vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
                add_to_log(message)
                progress = True
                break                                   # the list changed: start again


# ---------- Part 4: replicated store ----------

store = {}              # key -> list of concurrent versions {"value", "vc"}
last_write = {}         # key -> the largest own counter used for this key


def add_version(key, new):
    versions = store.setdefault(key, [])
    if any(vc_covers(old["vc"], new["vc"]) for old in versions):
        return                                          # we already have this version or a later one
    versions[:] = [old for old in versions if not vc_covers(new["vc"], old["vc"])] + [new]


def write(key, value, context):
    counter = max(context.get(NODE_ID, 0), last_write.get(key, 0)) + 1     # never the same counter twice
    last_write[key] = counter
    version = {"value": value, "vc": {**context, NODE_ID: counter}}
    add_version(key, version)
    broadcast({"type": "write", "key": key, "version": version})
    return version


def receive_write(sender, item):
    add_version(item["key"], item["version"])


# ---------- Part 6: bank account and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}          # id -> {"balance", "in_flight": {peer: [amounts]}, "open": peers whose marker is missing}


def transfer(to, amount):
    global balance
    balance -= amount
    channels[to].put({"type": "money", "amount": amount})


def receive_money(sender, item):
    global balance
    balance += item["amount"]
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:                  # sent before the sender's marker, so it was in flight
            snapshot["in_flight"][sender].append(item["amount"])


def record(sid):
    """Record the own balance and send a marker into every channel, all under the same lock."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast({"type": "marker", "id": sid})


def receive_marker(sender, item):
    if item["id"] not in snapshots:                     # first marker: record now
        record(item["id"])
    snapshots[item["id"]]["open"].discard(sender)       # nothing more from this channel belongs to the snapshot


RECEIVERS = {"chat": receive_chat, "write": receive_write, "money": receive_money, "marker": receive_marker}


# ---------- HTTP API ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 10        # drop connections that a network cut left half open

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_request(self, action):
        """Read the body, run the action under the lock, and answer after releasing it."""
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
            with lock:
                status, answer = action(unquote(self.path), body)
                answer = json.loads(json.dumps(answer))     # a copy: the state may change after the lock
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            status, answer = 400, {"error": f"bad request: {e!r}"}
        self.reply(status, answer)

    def do_GET(self):
        self.handle_request(self.get)

    def do_POST(self):
        self.handle_request(self.post)

    def do_PUT(self):
        self.handle_request(self.put)

    def get(self, path, body):
        if path == "/health":
            return 200, {"node": NODE_ID}
        if path == "/log":
            return 200, {"messages": log}
        if path.startswith("/kv/"):
            return 200, {"versions": store.get(path[len("/kv/"):], [])}
        if path == "/balance":
            return 200, {"balance": balance}
        if path.startswith("/snapshot/"):
            snapshot = snapshots.get(path[len("/snapshot/"):])
            if snapshot:
                return 200, {"done": not snapshot["open"], "balance": snapshot["balance"],
                             "in_flight": snapshot["in_flight"]}
        return 404, {"error": "not found"}

    def post(self, path, body):
        if path == "/say":
            return 200, say(body["text"])
        if path == "/transfer":
            to, amount = body["to"], body["amount"]
            if to not in PEERS or type(amount) is not int or amount <= 0:
                return 400, {"error": "'to' must be another node and 'amount' a positive integer"}
            transfer(to, amount)
            return 200, {"balance": balance}
        if path == "/snapshot":
            sid = f"{NODE_ID}-{uuid.uuid4().hex}"
            record(sid)
            return 200, {"id": sid}
        if path == "/internal":                         # only the other nodes use this one
            receive(body["from"], body["first"], body["items"])
            return 200, {}
        return 404, {"error": "not found"}

    def put(self, path, body):
        if path.startswith("/kv/"):
            return 200, write(path[len("/kv/"):], body["value"], body.get("context") or {})
        return 404, {"error": "not found"}

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    for channel in channels.values():
        threading.Thread(target=channel.run, daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
