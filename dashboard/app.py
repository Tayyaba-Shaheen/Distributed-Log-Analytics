
"""Streamlit dashboard for distributed log analytics."""

from __future__ import annotations

import logging
import time

import pandas as pd
import streamlit as st

from common.config import load_kafka_settings
from dashboard.data import (
    Monitor,
    make_pool,
    overall_status,
)

# ---------------------------------------------------------------------
# Page configuration
# ---------------------------------------------------------------------

st.set_page_config(
    page_title="Distributed Log Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

st.title("Distributed Real-Time Log Analytics")
st.caption("Monitoring and analytics for the Kafka processing pipeline")



# ---------------------------------------------------------------------
# Dashboard refresh settings
# ---------------------------------------------------------------------

with st.sidebar:
    st.header("Dashboard Controls")

    refresh_seconds = st.selectbox(
        "Refresh interval",
        options=[2, 5, 10, 15, 30],
        index=1,
        format_func=lambda value: f"{value} seconds",
    )

    auto_refresh = st.toggle(
        "Auto refresh",
        value=True,
    )

    st.divider()

    st.caption("Monitoring configuration")
    st.write("Kafka: Read-only monitoring")
    st.write("PostgreSQL: Read-only monitoring")


# ---------------------------------------------------------------------
# Initialize monitoring resources
# ---------------------------------------------------------------------

@st.cache_resource
def get_monitor():
    """Create shared monitoring resources."""
    pool = None

    try:
        pool = make_pool()
    except Exception:
        log.exception("Could not initialize PostgreSQL connection pool")

    return Monitor(
        kafka_settings=load_kafka_settings(),
        pool=pool,
    )


monitor = get_monitor()


# ---------------------------------------------------------------------
# Collect monitoring snapshot
# ---------------------------------------------------------------------

snapshot = monitor.snapshot()

status = overall_status(
    snapshot.kafka_ok,
    snapshot.db_ok,
)

st.caption(
    f"Last updated: {snapshot.taken_at.strftime('%Y-%m-%d %H:%M:%S UTC')}"
)

st.write(f"Overall system status: **{status}**")



# ---------------------------------------------------------------------
# System overview
# ---------------------------------------------------------------------

st.subheader("System Overview")

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Generated (topic offset)",
    f"{snapshot.generated:,}" if snapshot.kafka_ok else "Unavailable",
)

col2.metric(
    "Processed (topic offset)",
    f"{snapshot.processed_ok:,}" if snapshot.kafka_ok else "Unavailable",
)

col3.metric(
    "Failed (topic offset)",
    f"{snapshot.failed:,}" if snapshot.kafka_ok else "Unavailable",
)

col4.metric(
    "Events stored in PostgreSQL",
    f"{snapshot.stored:,}" if snapshot.db_ok else "Unavailable",
)

st.divider()

# ---------------------------------------------------------------------
# Infrastructure health
# ---------------------------------------------------------------------

st.subheader("Infrastructure Health")

health1, health2, health3 = st.columns(3)

health1.metric(
    "Kafka",
    "Connected" if snapshot.kafka_ok else "Unavailable",
)

health2.metric(
    "PostgreSQL",
    "Connected" if snapshot.db_ok else "Unavailable",
)

health3.metric(
    "Consumer Group Lag",
    f"{snapshot.lag_total:,}" if snapshot.kafka_ok else "Unavailable",
)

st.divider()


# ---------------------------------------------------------------------
# Event analytics
# ---------------------------------------------------------------------

st.subheader("Event Analytics")

analytics1, analytics2, analytics3, analytics4 = st.columns(4)

analytics1.metric(
    "Events / Second",
    f"{snapshot.events_per_s:.2f}" if snapshot.db_ok else "Unavailable",
)

analytics2.metric(
    "Average Latency",
    f"{snapshot.latency_ms:.2f} ms"
    if snapshot.db_ok and snapshot.latency_ms is not None
    else "N/A",
)

analytics3.metric(
    "Average Processing Time",
    f"{snapshot.avg_processing_ms:.2f} ms"
    if snapshot.db_ok and snapshot.avg_processing_ms is not None
    else "N/A",
)

analytics4.metric(
    "Total Processing Time",
    f"{snapshot.total_processing_s:.2f} s"
    if snapshot.db_ok
    else "Unavailable",
)

st.divider()


# ---------------------------------------------------------------------
# Event throughput chart
# ---------------------------------------------------------------------

st.subheader("Real-Time Event Throughput")

if snapshot.db_ok and snapshot.series:
    chart_data = pd.DataFrame(snapshot.series)

    chart_data = chart_data.set_index("timestamp")

    st.line_chart(
        chart_data["events_per_s"],
        y_label="Events per second",
        x_label="Time (UTC)",
    )
else:
    st.info("Event throughput data is currently unavailable.")

st.divider()


# ---------------------------------------------------------------------
# Event type distribution
# ---------------------------------------------------------------------

st.subheader("Event Type Distribution")

if snapshot.db_ok and snapshot.by_type:
    type_data = pd.DataFrame(snapshot.by_type)

    st.bar_chart(
        type_data.set_index("event_type")["count"],
        y_label="Number of events",
        x_label="Event type",
    )
else:
    st.info("Event-type statistics are currently unavailable.")

st.divider()



# ---------------------------------------------------------------------
# Worker monitoring
# ---------------------------------------------------------------------

st.subheader("Worker Monitoring")

if snapshot.db_ok and snapshot.workers:
    worker_data = pd.DataFrame([
        {
            "Worker": worker.worker_id,
            "Status": worker.state.upper(),
            "Host": worker.host,
            "Partitions": ", ".join(
                str(partition) for partition in worker.partitions
            ),
            "Processed": worker.processed,
            "Failed": worker.failed,
            "Errors": worker.errors,
            "Avg Processing (ms)": worker.avg_ms,
            "CPU (%)": worker.cpu,
            "RAM (MB)": worker.rss_mb,
            "Heartbeat Age (s)": worker.age_s,
        }
        for worker in snapshot.workers
    ])

    st.dataframe(
        worker_data,
        use_container_width=True,
        hide_index=True,
    )

    online_count = sum(
        worker.state == "online"
        for worker in snapshot.workers
    )

    st.caption(
        f"Online workers: {online_count} / {len(snapshot.workers)}"
    )
else:
    st.info("No worker heartbeat records are currently available.")

st.divider()


# ---------------------------------------------------------------------
# Kafka partition monitoring
# ---------------------------------------------------------------------

st.subheader("Kafka Partition Monitoring")

if snapshot.kafka_ok and snapshot.lag_by_partition:
    partition_data = pd.DataFrame([
        {
            "Partition": partition,
            "Consumer Lag": lag,
        }
        for partition, lag in sorted(
            snapshot.lag_by_partition.items()
        )
    ])

    st.bar_chart(
        partition_data.set_index("Partition"),
        y_label="Messages behind",
    )

    st.dataframe(
        partition_data,
        use_container_width=True,
        hide_index=True,
    )
else:
    st.info("Kafka partition information is currently unavailable.")

st.divider()


# ---------------------------------------------------------------------
# Main laptop resource monitoring
# ---------------------------------------------------------------------

st.subheader("Main Laptop Resources")

resource1, resource2 = st.columns(2)

resource1.metric(
    "CPU Usage",
    f"{snapshot.cpu_percent:.1f}%",
)

resource1.progress(
    min(max(snapshot.cpu_percent / 100, 0.0), 1.0)
)

resource2.metric(
    "RAM Usage",
    f"{snapshot.ram_percent:.1f}%",
)

resource2.progress(
    min(max(snapshot.ram_percent / 100, 0.0), 1.0)
)

st.caption(
    f"RAM currently used: {snapshot.ram_used_gb:.2f} GB"
)

st.divider()





# ---------------------------------------------------------------------
# Monitoring errors
# ---------------------------------------------------------------------

if snapshot.errors:
    st.subheader("Monitoring Warnings")

    for error in snapshot.errors:
        st.warning(error)


# ---------------------------------------------------------------------
# Dashboard footer
# ---------------------------------------------------------------------

st.divider()

st.caption(
    "Distributed Real-Time Log Analytics | "
    "Read-only monitoring dashboard"
)


# ---------------------------------------------------------------------
# Automatic refresh
# ---------------------------------------------------------------------

if auto_refresh:
    time.sleep(refresh_seconds)
    st.rerun()