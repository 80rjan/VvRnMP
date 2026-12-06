"""Replays Binance spot trades into Kafka as a simulated real-time stream.

Reads the daily trade files (data/<SYMBOL>-trades-<DATE>.zip, CSV without header:
trade_id, price, qty, quote_qty, time [microseconds], is_buyer_maker, is_best_match),
merges all symbols by event time and sends each trade to Kafka as JSON, with the symbol
as the Kafka key.

* Speed-up: --speedup 60 means one hour of data is sent in one minute of wall-clock time.
  --speedup 0 sends as fast as possible.
* Disorder: each trade is, with probability --late-prob, held back and sent only after the
  stream has advanced by a random delay of up to --max-delay seconds of event time. A trade
  is therefore never more than --max-delay seconds older than the newest trade already sent.
  This is the bound the Flink watermark strategy is configured with.
"""

import argparse
import csv
import glob
import heapq
import io
import json
import os
import random
import sys
import time
import zipfile
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

DEFAULT_SYMBOLS = "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT"


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data-dir", default=os.path.join(os.path.dirname(__file__), "..", "data"))
    p.add_argument("--date", default="2026-10-15", help="day of the trade files (YYYY-MM-DD)")
    p.add_argument("--symbols", default=DEFAULT_SYMBOLS, help="comma separated, e.g. BTCUSDT,ETHUSDT")
    p.add_argument("--start", default=None,
                   help="first event time to send, UTC, e.g. 12:00 or 2026-10-15T12:00 (default: start of file)")
    p.add_argument("--minutes", type=float, default=None,
                   help="how many minutes of event time to send (default: until the end of the files)")
    p.add_argument("--speedup", type=float, default=60.0,
                   help="event-time seconds per wall-clock second (60 = 1h of data per minute, 0 = no pacing)")
    p.add_argument("--late-prob", type=float, default=0.05, help="fraction of trades sent out of order")
    p.add_argument("--max-delay", type=float, default=5.0, help="maximum out-of-order delay, event-time seconds")
    p.add_argument("--seed", type=int, default=42, help="random seed, so runs send the same sequence")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="binance-trades")
    p.add_argument("--partitions", type=int, default=3, help="partitions if the topic has to be created")
    return p.parse_args()


def parse_start(value, date):
    if value is None:
        return None
    text = value if "T" in value else f"{date}T{value}"
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp() * 1000)


def read_trades(path, symbol, start_ms=None):
    """Yields (event_time_ms, trade_dict) for one symbol file (already sorted by time)."""
    with zipfile.ZipFile(path) as zf:
        name = zf.namelist()[0]
        with zf.open(name) as raw:
            for row in csv.reader(io.TextIOWrapper(raw, encoding="utf-8")):
                if not row or not row[0].isdigit():  # skip a header line if a file has one
                    continue
                time_us = int(row[4])
                # Older Binance files use milliseconds, newer ones microseconds.
                ts_ms = time_us // 1000 if time_us > 10**14 else time_us
                if start_ms is not None and ts_ms < start_ms:
                    continue
                yield ts_ms, {
                    "symbol": symbol,
                    "tradeId": int(row[0]),
                    "price": float(row[1]),
                    "qty": float(row[2]),
                    "quoteQty": float(row[3]),
                    "isBuyerMaker": row[5].strip().lower() == "true",
                    "ts": ts_ms,
                }


def merged_trades(args, start_ms):
    streams = []
    for symbol in [s.strip().upper() for s in args.symbols.split(",") if s.strip()]:
        path = os.path.join(args.data_dir, f"{symbol}-trades-{args.date}.zip")
        if not glob.glob(path):
            sys.exit(f"missing {path} - run ./download_data.sh first")
        # (ts, symbol) makes the merge order deterministic for equal timestamps
        streams.append(((ts, t["symbol"], t["tradeId"], t) for ts, t in read_trades(path, symbol, start_ms)))
    for ts, _, _, trade in heapq.merge(*streams):
        yield ts, trade


def ensure_topic(args):
    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap)
    try:
        admin.create_topics([NewTopic(args.topic, num_partitions=args.partitions, replication_factor=1)])
        print(f"created topic {args.topic} with {args.partitions} partitions")
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def main():
    sys.stdout.reconfigure(line_buffering=True)  # show progress when output is redirected
    args = parse_args()
    rnd = random.Random(args.seed)
    start_ms = parse_start(args.start, args.date)
    end_ms = start_ms + int(args.minutes * 60_000) if (start_ms is not None and args.minutes) else None
    max_delay_ms = int(args.max_delay * 1000)

    ensure_topic(args)
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
        linger_ms=20,
        batch_size=256 * 1024,
        acks=1,
    )

    held = []  # heap of (release_event_time, seq, trade): trades deliberately sent late
    seq = 0
    sent = late = 0
    first_ts = None
    wall_start = time.time()
    last_report = wall_start

    def send(trade):
        producer.send(args.topic, key=trade["symbol"], value=trade)

    try:
        for ts, trade in merged_trades(args, start_ms):
            if end_ms is None and args.minutes and first_ts is not None and ts >= first_ts + args.minutes * 60_000:
                break
            if end_ms is not None and ts >= end_ms:
                break
            if first_ts is None:
                first_ts = ts
                print(f"first event time {datetime.fromtimestamp(ts / 1000, timezone.utc).isoformat()}")

            # Pacing: event time ts should be sent at wall_start + (ts - first_ts) / speedup.
            if args.speedup > 0:
                wait = wall_start + (ts - first_ts) / 1000.0 / args.speedup - time.time()
                if wait > 0:
                    time.sleep(wait)

            # Release held-back trades whose delay has elapsed (in event time), before this trade.
            while held and held[0][0] <= ts:
                send(heapq.heappop(held)[2])
                sent += 1

            if max_delay_ms > 0 and rnd.random() < args.late_prob:
                delay = rnd.randint(1, max_delay_ms)
                heapq.heappush(held, (ts + delay, seq, trade))
                late += 1
            else:
                send(trade)
                sent += 1
            seq += 1

            now = time.time()
            if now - last_report >= 5:
                last_report = now
                print(f"sent {sent:,} trades ({late:,} delayed), event time "
                      f"{datetime.fromtimestamp(ts / 1000, timezone.utc):%H:%M:%S}, "
                      f"{sent / (now - wall_start):,.0f} msg/s")
        while held:
            send(heapq.heappop(held)[2])
            sent += 1
    except KeyboardInterrupt:
        print("interrupted")
    finally:
        producer.flush()
        producer.close()
    took = time.time() - wall_start
    print(f"done: sent {sent:,} trades ({late:,} delayed) in {took:.1f}s")


if __name__ == "__main__":
    main()
