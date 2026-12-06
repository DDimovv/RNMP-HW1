# /// script
# requires-python = ">=3.10"
# dependencies = ["streamlit>=1.40", "kafka-python==2.3.3", "pandas", "altair>=5"]
# ///
import json
import sys
import threading
import uuid
from collections import deque

BOOTSTRAP = "localhost:9092"
TOPICS = ["token-stats", "token-alerts", "token-late"]
LINE_COLOR = "#2a78d6"
METRICS = {"transfers": "Transfers", "volume": "Volume", "avg": "Average transfer", "max": "Largest transfer"}


class Store:
    def __init__(self):
        self.lock = threading.Lock()
        self.stats = {}
        self.alerts = deque(maxlen=500)
        self.late = deque(maxlen=500)
        self.counts = {"whale": 0, "token_silent": 0, "late": 0}


def consume(store, from_beginning):
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(*TOPICS,
                             bootstrap_servers=BOOTSTRAP,
                             group_id="dashboard-" + uuid.uuid4().hex[:8],
                             auto_offset_reset="earliest" if from_beginning else "latest",
                             enable_auto_commit=False)
    for message in consumer:
        record = json.loads(message.value.decode("utf-8"))
        with store.lock:
            if message.topic == "token-stats":
                store.stats[(record["symbol"], record["window_start"])] = record
            elif message.topic == "token-alerts":
                store.alerts.appendleft(record)
                store.counts[record["alert"]] = store.counts.get(record["alert"], 0) + 1
            else:
                store.late.appendleft(record)
                store.counts["late"] += 1


def app():
    import altair as alt
    import pandas as pd
    import streamlit as st

    from_beginning = "--from-beginning" in sys.argv

    @st.cache_resource
    def start():
        store = Store()
        threading.Thread(target=consume, args=(store, from_beginning), daemon=True).start()
        return store

    store = start()
    st.set_page_config(page_title="ETH token transfers", layout="wide")
    st.title("ETH token transfers, live")
    st.caption(f"Kafka {BOOTSTRAP}: {', '.join(TOPICS)} "
               f"({'from the beginning' if from_beginning else 'new messages only'})")
    metric = st.radio("Metric per window", list(METRICS), format_func=METRICS.get, horizontal=True)

    @st.fragment(run_every="1s")
    def live():
        with store.lock:
            stats = pd.DataFrame(list(store.stats.values()))
            alerts = pd.DataFrame(list(store.alerts))
            late = pd.DataFrame(list(store.late))
            counts = dict(store.counts)

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Windows", len(stats))
        c2.metric("Whale alerts", counts.get("whale", 0))
        c3.metric("Silent alerts", counts.get("token_silent", 0))
        c4.metric("Late transfers", counts["late"])
        last = pd.to_datetime(stats["window_end"].max(), unit="ms").strftime("%H:%M") if len(stats) else "-"
        c5.metric("Last window end (UTC)", last)

        if len(stats):
            stats["window_end"] = pd.to_datetime(stats["window_end"], unit="ms")
            order = stats.groupby("symbol")["transfers"].sum().sort_values(ascending=False).index.tolist()
            base = alt.Chart(stats).encode(
                x=alt.X("window_end:T", title=None, axis=alt.Axis(format="%H:%M", grid=False)),
                y=alt.Y(f"{metric}:Q", title=None, axis=alt.Axis(gridOpacity=0.3)))
            line = base.mark_line(color=LINE_COLOR, strokeWidth=2)
            hover = base.mark_circle(size=120, opacity=0).encode(tooltip=[
                alt.Tooltip("symbol:N", title="Token"),
                alt.Tooltip("window_end:T", title="Window end", format="%H:%M"),
                alt.Tooltip("transfers:Q", title="Transfers", format=","),
                alt.Tooltip("volume:Q", title="Volume", format=",.2f"),
                alt.Tooltip("avg:Q", title="Average", format=",.2f"),
                alt.Tooltip("max:Q", title="Largest", format=",.2f")])
            chart = (alt.layer(line, hover, data=stats)
                     .properties(width=260, height=140)
                     .facet(facet=alt.Facet("symbol:N", title=None, sort=order), columns=4)
                     .resolve_scale(y="independent"))
            st.subheader(f"{METRICS[metric]} per 5-min window, by token")
            st.altair_chart(chart, use_container_width=False)
        else:
            st.info("Waiting for the first window. Start the Flink job and the producer. "
                    "If they already ran, restart the dashboard with --from-beginning.")

        left, right = st.columns(2)
        with left:
            st.subheader("Alerts (newest first)")
            if len(alerts):
                alerts["time"] = pd.to_datetime(alerts["time"], unit="ms").dt.strftime("%H:%M:%S")
                cols = [c for c in ["time", "alert", "symbol", "amount", "avg", "ratio", "silent_for_s", "tx"]
                        if c in alerts]
                st.dataframe(alerts[cols], hide_index=True, height=360)
            else:
                st.write("No alerts yet.")
        with right:
            st.subheader("Late transfers (side output)")
            if len(late):
                late["time"] = pd.to_datetime(late["time"], unit="ms").dt.strftime("%H:%M:%S")
                st.dataframe(late[["time", "symbol", "amount", "block", "tx"]], hide_index=True, height=360)
            else:
                st.write("No late transfers yet.")

    live()


if __name__ == "__main__":
    from streamlit.runtime import exists

    if exists():
        app()
    else:
        from streamlit.web import cli

        sys.argv = ["streamlit", "run", __file__, "--server.headless", "true", "--server.address", "localhost", "--", *sys.argv[1:]]
        sys.exit(cli.main())
