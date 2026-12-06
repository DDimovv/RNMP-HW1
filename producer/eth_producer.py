# /// script
# requires-python = ">=3.10"
# dependencies = ["pyarrow>=15", "kafka-python==2.3.3"]
# ///
import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

import pyarrow.compute as pc
import pyarrow.parquet as pq
from kafka import KafkaProducer

TOKENS = {
    "0xdac17f958d2ee523a2206206994597c13d831ec7": ("USDT", 6),
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": ("USDC", 6),
    "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2": ("WETH", 18),
    "0x6b175474e89094c44da98b954eedeac495271d0f": ("DAI", 18),
    "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599": ("WBTC", 8),
    "0x514910771af9ca656af840dff83e8264ecf986ca": ("LINK", 18),
    "0x95ad61b0a150d79219dcf64e1e6cc01f0b64c4ce": ("SHIB", 18),
    "0x6982508145454ce325ddbe47a25d4ec3d2311933": ("PEPE", 18),
}
COLUMNS = ["token_address", "from_address", "to_address", "value",
           "transaction_hash", "log_index", "block_number", "block_timestamp"]


def short_address(padded: str) -> str:
    return "0x" + padded[-40:]


def load(path, start, hours):
    filters = [("token_address", "in", list(TOKENS))]
    if start is not None:
        end = start + timedelta(hours=hours)
        filters += [("block_timestamp", ">=", start.replace(tzinfo=None)),
                    ("block_timestamp", "<", end.replace(tzinfo=None))]
    table = pq.read_table(path, columns=COLUMNS, filters=filters)
    table = table.sort_by([("block_number", "ascending"), ("log_index", "ascending")]).combine_chunks()
    ts_ms = pc.cast(pc.cast(table["block_timestamp"], "timestamp[ms]"), "int64").to_pylist()
    return table, ts_ms


def message(table, i, ts):
    token = table["token_address"][i].as_py()
    symbol, decimals = TOKENS[token]
    return {"token": token, "symbol": symbol,
            "from": short_address(table["from_address"][i].as_py()),
            "to": short_address(table["to_address"][i].as_py()),
            "amount": (table["value"][i].as_py() or 0.0) / 10 ** decimals,
            "tx": table["transaction_hash"][i].as_py(),
            "block": table["block_number"][i].as_py(),
            "timestamp": ts}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--file", required=True, help="Parquet file from producer/download.sh")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="token_transfers")
    p.add_argument("--start", help="UTC start, e.g. 2026-10-10T12:00 (default: whole file)")
    p.add_argument("--hours", type=float, default=1.0, help="how many hours of data after --start")
    p.add_argument("--speedup", type=float, default=60.0, help="60 = one hour of data per minute")
    p.add_argument("--disorder-ratio", type=float, default=0.3, help="fraction of transfers sent out of order")
    p.add_argument("--disorder-ms", type=int, default=20_000, help="max random delay (event time) of those")
    p.add_argument("--late-ratio", type=float, default=0.0, help="fraction of transfers sent very late")
    p.add_argument("--late-ms", type=int, default=360_000, help="delay (event time) of late transfers")
    p.add_argument("--seed", type=int, default=42, help="same seed = same order on every run")
    args = p.parse_args()

    start = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc) if args.start else None
    t0 = time.time()
    table, ts_ms = load(args.file, start, args.hours)
    if not ts_ms:
        raise SystemExit("no transfers selected - check --file / --start / --hours")
    print(f"loaded {len(ts_ms):,} transfers of {len(TOKENS)} tokens in {time.time() - t0:.1f} s, "
          f"{datetime.fromtimestamp(ts_ms[0] / 1000, timezone.utc):%Y-%m-%d %H:%M:%S} - "
          f"{datetime.fromtimestamp(ts_ms[-1] / 1000, timezone.utc):%H:%M:%S} UTC")

    rng = random.Random(args.seed)
    send_at = []
    disordered = late = 0
    for ts in ts_ms:
        r = rng.random()
        if r < args.late_ratio:
            delay = args.late_ms
            late += 1
        elif r < args.late_ratio + args.disorder_ratio:
            delay = rng.uniform(0, args.disorder_ms)
            disordered += 1
        else:
            delay = 0
        send_at.append(ts + delay)
    order = sorted(range(len(ts_ms)), key=lambda i: (send_at[i], i))
    print(f"{disordered:,} transfers out of order (up to {args.disorder_ms} ms), "
          f"{late:,} late (+{args.late_ms} ms), speedup x{args.speedup:g}")

    producer = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=20,
                             key_serializer=str.encode,
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    data_start = send_at[order[0]]
    wall_start = time.time()
    last_report = wall_start
    for n, i in enumerate(order, 1):
        wait = wall_start + (send_at[i] - data_start) / 1000 / args.speedup - time.time()
        if wait > 0:
            time.sleep(wait)
        record = message(table, i, ts_ms[i])
        producer.send(args.topic, key=record["token"], value=record)
        if time.time() - last_report >= 5:
            last_report = time.time()
            print(f"sent {n:,}/{len(order):,}  data time "
                  f"{datetime.fromtimestamp(send_at[i] / 1000, timezone.utc):%H:%M:%S}  "
                  f"({n / (last_report - wall_start):,.0f} msg/s)")
    producer.flush()
    print(f"done: {len(order):,} transfers in {time.time() - wall_start:.1f} s")


if __name__ == "__main__":
    main()
