# Documentation

## 1. Dataset and key

- **Dataset:** AWS Public Blockchain Data, Ethereum `token_transfers`, 2026-10-10
  (https://registry.opendata.aws/aws-public-blockchain/). One Parquet file: 641 MB, 4,425,087 transfers.
- **Selection:** 8 tokens (USDT, USDC, WETH, DAI, WBTC, LINK, SHIB, PEPE), 12:00–13:00 UTC: 69,758 transfers.
  USDT 34,244, USDC 23,825, WETH 10,106, the rest 145–434 each. The other tokens have too few transfers for
  per-token windows, and their decimals are unknown.
- **Cleaning (producer):** addresses: last 20 of 32 bytes. `amount = value / 10^decimals` (6 for USDT/USDC,
  8 for WBTC, 18 for the rest). The file is not sorted, so the producer sorts by `(block_number, log_index)`.
- **Key:** `token_address`. It is the Kafka key and the `keyBy` key in both modules. The topic has 4 partitions.
- **Event time:** `block_timestamp`. One block every ~12 s, and all transfers in a block share its timestamp.

## 2. Architecture

```
download.sh → Parquet → eth_producer.py → Kafka 'token_transfers' (4 partitions, key = token_address)
                                              │
                     Flink EthTransfersJob ── KafkaSource (--offsets earliest|latest)
                                              │  boundedOutOfOrderness(30 s), idleness 10 s
                        ┌─────────────────────┴──────────────────────┐
            keyBy(token) → Sliding 5 min / 1 min          keyBy(token) → WhaleDetector
            AggregateFunction + ProcessWindowFunction     (KeyedProcessFunction)
            late side output                                      │
                        │                                         │
              Kafka 'token-stats', 'token-late'           Kafka 'token-alerts'
                        └──────────► dashboard.py (Streamlit) ◄───┘
```

Mapping to the class demo:

| Demo | This project |
|---|---|
| `Common`, `ClickEvent` | `Common`, `TransferEvent` |
| `Step5RevenueStats` | `TokenStats` |
| `Step6AbandonedCart` | `WhaleDetector` |
| `Step4LateData` | late side output |

One change: the window accumulator is a POJO (`Stats`) instead of `DoubleSummaryStatistics`. With checkpointing
on, Kryo cannot serialize `DoubleSummaryStatistics` on Java 17+, so every checkpoint failed and the job restarted
in a loop.

## 3. Producer

- Library: `kafka-python`, as in the course's `produce_messages.py`.
- Timing: transfer *i* is sent at `wall_start + (send_time_i − send_time_0) / speedup`. At speedup 60 the hour
  takes 65.6 s (~1,060 msg/s).
- Disorder: 30% of transfers (`--disorder-ratio`) get `send_time = block_time + U(0, 20 s)` (`--disorder-ms`).
  Maximum disorder is 20 s.
- Late events: 0.1% (`--late-ratio`, 80 transfers) get `send_time = block_time + 360 s` (`--late-ms`).
- `timestamp` is always the real block time; only the sending order changes. `--seed` fixes the order.

## 4. Analytics module

Per token: sliding event-time window, 5 min, slide 1 min. Output: `transfers`, `volume`, `avg`, `max`,
`window_start`, `window_end`. `AggregateFunction` keeps `{count, sum, max}` per window; `ProcessWindowFunction`
adds the window bounds. 472 rows for the hour.

## 5. Event-driven module

`WhaleDetector` (`KeyedProcessFunction<String, TransferEvent, String>`), state per token:

| State | Meaning |
|---|---|
| `avg-amount` | exponential moving average of amounts, α = 0.005 |
| `seen` | transfer count; no alerts during the first 100 |
| `deadline` | time of the pending event-time timer |
| `symbol` | token symbol, for the timer's alert |

- **whale:** amount > 200 × average (`--whale-factor`). Alerts per hour by factor: 50 → 313, 100 → 176,
  200 → 77, 500 → 36.
- **token_silent:** each transfer sets `deadline = max(deadline, block_time + 90 s)` (`--silence-s`), deletes the
  old timer and registers a new one. `onTimer` emits the alert. Longest gaps: USDT/USDC/WETH 24 s, DAI/LINK 96 s,
  WBTC 108 s, SHIB 168 s, PEPE 192 s. Latest runs: 6 alerts (SHIB, PEPE).

## 6. Watermarks

- Bound: 30 s (`--ooo`) = 20 s maximum disorder + 10 s margin. A larger bound only delays results.
- The 360 s late transfers exceed window (300 s) + bound (30 s), so they miss all 5 windows and go to the side
  output (`token-late`): 71 of 80 in the latest run. The other 9 belong to windows that never closed (section 7).
- With a smaller delay (e.g. 120 s), a transfer misses only its oldest windows and is still counted in the newer
  ones. Flink sends to the side output only when an element is late for all its windows.
- `withIdleness(10 s)`: with 4 partitions and higher parallelism, some source subtasks get no data. Without
  idleness their watermark stays at −∞ and no window fires.

## 7. Earliest vs latest

Same data, `--seed 42`, each mode run twice.

| | latest | earliest |
|---|---|---|
| Duration | ~66 s | ~10 s (18 s with JVM start) |
| token-stats rows | 472 | 472 |
| Same as other run, same mode | 471 / 472 | 472 / 472 |
| Same as other mode | 329 / 472 | 143 windows have more transfers (+375) |
| Whale alerts | 77 | 77, identical |
| token_silent alerts | 6 | 0 |
| Side output (late) | 71, 69 | 0 |

- **Whales are identical:** they depend only on per-token order, which is the partition order, and not on
  watermarks.
- **Windows and timers differ:** they depend on when the watermark advances. Flink emits it every 200 ms of wall
  time (`pipeline.auto-watermark-interval`).
  - Latest: 200 ms ≈ 12 s of data. The watermark follows the data closely, so late transfers are dropped and
    silences are detected. Runs differ slightly because the 200 ms ticks land at different points.
  - Earliest: 200 ms covers minutes of data, processed before the watermark moves. Late transfers are counted
    (+375 ≈ 80 × up to 5 windows), and the next SHIB/PEPE transfer cancels the timer before it fires. Both runs
    are identical.
- **End of data:** the watermark stops at the last block time − 30 s (12:59:30). Later windows and pending timers
  never fire. Idleness does not advance the watermark. Fix: a bounded source
  (`setBounded(OffsetsInitializer.latest())`) emits a final +∞ watermark.

## 8. Dashboard (bonus)

`dashboard/dashboard.py` (Streamlit). A background `kafka-python` consumer reads `token-stats`, `token-alerts`
and `token-late`. Windows are keyed by `(symbol, window_start)`. Refreshes every second. Shows:

- counters: windows, whale alerts, silent alerts, late transfers, last window end;
- one chart per token for the chosen metric, each with its own y-axis;
- tables of alerts and late transfers.

![Dashboard, counters and charts](docs/dashboard-top.jpg)

![Dashboard, alerts and late transfers](docs/dashboard-bottom.jpg)
