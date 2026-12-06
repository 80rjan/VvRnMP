"""Live dashboard for the two output topics (candles + alerts).

A background thread reads the Kafka topics and pushes every message to the browser with
Server-Sent Events. Standard library only (plus kafka-python).

    uv run dashboard/dashboard.py                    # topics binance-candles, binance-alerts
    uv run dashboard/dashboard.py --run-name latest  # topics binance-candles-latest, ...
    uv run dashboard/dashboard.py --from-beginning   # also show what is already in the topics

Then open http://localhost:8050
"""
import argparse
import json
import os
import queue
import sys
import threading
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from kafka import KafkaConsumer

HERE = os.path.dirname(os.path.abspath(__file__))


class Hub:
    """Keeps recent history (for browsers that connect later) and fans messages out to clients."""

    def __init__(self):
        self.lock = threading.Lock()
        self.candles = defaultdict(lambda: deque(maxlen=240))
        self.alerts = deque(maxlen=300)
        self.clients = []

    def publish(self, kind, data):
        with self.lock:
            if kind == "candle":
                self.candles[data["symbol"]].append(data)
            else:
                self.alerts.append(data)
            for q in self.clients:
                q.put((kind, data))

    def subscribe(self):
        q = queue.Queue(maxsize=10_000)
        with self.lock:
            snapshot = {"candles": {s: list(d) for s, d in self.candles.items()}, "alerts": list(self.alerts)}
            self.clients.append(q)
        return q, snapshot

    def unsubscribe(self, q):
        with self.lock:
            if q in self.clients:
                self.clients.remove(q)


def consume(hub, args, topics):
    consumer = KafkaConsumer(*topics.values(), bootstrap_servers=args.bootstrap, group_id=None,
                             auto_offset_reset="earliest" if args.from_beginning else "latest",
                             enable_auto_commit=False)
    kind_of = {topic: kind for kind, topic in topics.items()}
    print(f"reading {', '.join(topics.values())} from {'the beginning' if args.from_beginning else 'now on'}")
    for msg in consumer:
        try:
            hub.publish(kind_of[msg.topic], json.loads(msg.value))
        except ValueError:
            pass


def make_handler(hub):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *a):
            pass

        def do_GET(self):
            if self.path in ("/", "/index.html"):
                with open(os.path.join(HERE, "index.html"), "rb") as f:
                    body = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/events":
                self.stream()
            else:
                self.send_error(404)

        def stream(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            q, snapshot = hub.subscribe()
            try:
                self.send_event("snapshot", snapshot)
                while True:
                    try:
                        kind, data = q.get(timeout=15)
                        self.send_event(kind, data)
                    except queue.Empty:
                        self.wfile.write(b": keep-alive\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                hub.unsubscribe(q)

        def send_event(self, kind, data):
            self.wfile.write(f"event: {kind}\ndata: {json.dumps(data)}\n\n".encode("utf-8"))
            self.wfile.flush()

    return Handler


def main():
    sys.stdout.reconfigure(line_buffering=True)  # show progress when output is redirected
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--run-name", default=None, help="same as the Flink job's --run-name")
    p.add_argument("--from-beginning", action="store_true")
    p.add_argument("--port", type=int, default=8050)
    args = p.parse_args()

    suffix = f"-{args.run_name}" if args.run_name else ""
    topics = {"candle": f"binance-candles{suffix}", "alert": f"binance-alerts{suffix}"}
    hub = Hub()
    threading.Thread(target=consume, args=(hub, args, topics), daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(hub))
    server.daemon_threads = True
    print(f"dashboard on http://localhost:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
