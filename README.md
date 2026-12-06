# РНМП ДЗ1: Ethereum token transfers with Apache Flink

**Dataset:** AWS Public Blockchain Data, `v1.0/eth/token_transfers/`, one Parquet file per day (~640 MB).
https://registry.opendata.aws/aws-public-blockchain/

**Key:** `token_address` (8 tokens: USDT, USDC, WETH, DAI, WBTC, LINK, SHIB, PEPE).
**Event time:** `block_timestamp`.

```
eth_producer.py ──► Kafka 'token_transfers' (key = token_address)
                         │
                Flink EthTransfersJob (event time, watermarks, --offsets earliest|latest)
                 ├─ analytics:     keyBy(token) → sliding window 5 min / 1 min → Kafka 'token-stats'
                 │                 (late transfers → side output)               → Kafka 'token-late'
                 └─ event-driven:  keyBy(token) → WhaleDetector (state + timers)  → Kafka 'token-alerts'
                                                                                         │
                                          dashboard/dashboard.py (Streamlit) ◄───────────┘ all 3 topics
```

| File | What it is | Copied from (class demo `flink-demo/`) |
|---|---|---|
| `producer/download.sh` | downloads one day of data into `data/` | |
| `producer/eth_producer.py` | Parquet → Kafka, sorted by time, speedup, disorder, late events | Kafka calls as in the course's `produce_messages.py` (`kafka-python`), flags as in `DEMO.md` |
| `Common.java` | Kafka source/sink, args, JSON deserializer, `--offsets` | `Common.java` |
| `TransferEvent.java` | POJO for one transfer | `ClickEvent.java` |
| `TokenStats.java` | `AggregateFunction` + `ProcessWindowFunction` | `Step5RevenueStats.java` |
| `WhaleDetector.java` | `KeyedProcessFunction` with state + event-time timer | `Step6AbandonedCart.java` |
| `EthTransfersJob.java` | `main`: watermarks, both modules, late side output | Step 5 + Step 4 + Step 6 |
| `dashboard/dashboard.py` | live dashboard over the 3 output topics (bonus) | Kafka consumer as in the course's `consume_messages.py` |
| `DOCS.pdf` | documentation | |

## Requirements

Docker, Java 17, Maven, Python 3 + [uv](https://docs.astral.sh/uv/), Git.

## 1. Kafka (from the course repo)

```bash
git clone https://github.com/stefanandonov/RNMP_homework1.git && cd RNMP_homework1
docker compose up -d --wait
```

Create the input topic with 4 partitions (otherwise Kafka auto-creates it with 1):

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic token_transfers --partitions 4
```

## 2. Download the data (~640 MB)

```bash
./producer/download.sh 2026-10-10
```

## 3. Build and start the Flink job

```bash
mvn clean package -DskipTests
```

**IntelliJ:** JDK 17, run `EthTransfersJob` with `--offsets latest` (the `.run/` configurations do this).
On `NoClassDefFoundError`, tick *Add dependencies with "provided" scope to classpath*.

**Terminal:** `mvn exec:java` fails ("Could not deserialize stream node ... CommitterOperatorFactory"). Use `java`:

```bash
mvn -q -Pide dependency:build-classpath -Dmdep.outputFile=target/cp.txt && mvn -q compile
```

```bash
java -cp "target/classes:$(cat target/cp.txt)" mk.ukim.finki.rnmp.hw1.EthTransfersJob --offsets latest
```

**Docker Flink cluster** (demo's `CLUSTER.md`): `-c mk.ukim.finki.rnmp.hw1.EthTransfersJob`,
arguments `--bootstrap kafka:9093 --offsets latest`.

| Argument | Default | Meaning |
|---|---|---|
| `--offsets earliest\|latest` | `latest` | where the Kafka source starts |
| `--ooo` | `30` | watermark bound (allowed out-of-orderness), in seconds |
| `--window-min` / `--slide-min` | `5` / `1` | sliding window size and slide, in minutes |
| `--whale-factor` | `200` | whale = amount > factor × the token's moving average |
| `--silence-s` | `90` | `token_silent` alert after this many seconds (event time) without a transfer |
| `--bootstrap` | `localhost:9092` | `kafka:9093` on the Docker Flink cluster |

## 4. Start the producer

```bash
uv run producer/eth_producer.py --file data/token_transfers_2026-10-10.parquet --start 2026-10-10T12:00 --hours 1 --speedup 60 --late-ratio 0.001
```

| Flag | Default | Meaning |
|---|---|---|
| `--start`, `--hours` | whole file, `1` | UTC time range to send |
| `--speedup` | `60` | 60 = one hour of data per minute |
| `--disorder-ratio`, `--disorder-ms` | `0.3`, `20000` | fraction delayed by a random 0..`disorder-ms` (out of order) |
| `--late-ratio`, `--late-ms` | `0`, `360000` | fraction delayed by `late-ms` (late events). Must exceed 5.5 min (window + bound) to reach the side output |
| `--seed` | `42` | same seed = same sending order |

## 5. Read the results

In the course repo:

```bash
./run.sh consume_messages.py token-stats
```

```bash
./run.sh consume_messages.py token-alerts
```

```bash
./run.sh consume_messages.py token-late
```

Example output (2026-10-10, 12:00–13:00 UTC):

```json
{"token":"0xdac17f958d2ee523a2206206994597c13d831ec7","symbol":"USDT","window_start":1791633900000,"window_end":1791634200000,"transfers":2887,"volume":13222941.20,"avg":4580.17,"max":8274989.03}
{"alert":"whale","token":"0x2260fac5e5542a773aa44fbcfedf7c193bc2c599","symbol":"WBTC","amount":1314.53,"avg":0.22,"ratio":5906.2,"from":"0xbbbbbbbbbb9cc5e90e3b3af64bdaf62c37eeffcb","to":"0x00acd5005200e7009beb000000e35e1e002b5565","tx":"0x0ec71334...","block":26161976,"time":1791634607000}
{"alert":"token_silent","token":"0x6982508145454ce325ddbe47a25d4ec3d2311933","symbol":"PEPE","last_transfer":1791633647000,"silent_for_s":90,"time":1791633737000}
```

## 6. Dashboard (bonus)

Start before the producer; open http://localhost:8501:

```bash
uv run dashboard/dashboard.py
```

Include results already in the topics:

```bash
uv run dashboard/dashboard.py --from-beginning
```

## Earliest vs latest: how to test

1. **latest:** start the job with `--offsets latest`, then the producer.
2. **earliest:** with data already in `token_transfers`, start the job with `--offsets earliest`.

Consumer groups: `hw1-eth-latest` / `hw1-eth-earliest`. To start over, delete the topics or run `docker compose down -v`.

Documentation: `DOCS.pdf` (source `DOCS.md`).
