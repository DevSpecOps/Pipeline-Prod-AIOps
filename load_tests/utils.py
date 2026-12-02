import logging
import subprocess
import time
import docker
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from clickhouse_driver import Client
from kafka import KafkaConsumer, KafkaAdminClient, TopicPartition
from kafka.errors import NoBrokersAvailable

# Logging setup
def setup_logger(name, log_file=None):
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    console = logging.StreamHandler()
    console.setFormatter(formatter)
    logger.addHandler(console)
    if log_file:
        fh = logging.FileHandler(log_file)
        fh.setFormatter(formatter)
        logger.addHandler(fh)
    return logger

# Docker helpers
def get_docker_client():
    return docker.from_env()

def stop_container(container_name):
    client = get_docker_client()
    try:
        container = client.containers.get(container_name)
        container.stop()
        logging.info(f"Container {container_name} stopped")
        return True
    except Exception as e:
        logging.error(f"Failed to stop {container_name}: {e}")
        return False

def start_container(container_name):
    client = get_docker_client()
    try:
        container = client.containers.get(container_name)
        container.start()
        logging.info(f"Container {container_name} started")
        return True
    except Exception as e:
        logging.error(f"Failed to start {container_name}: {e}")
        return False

# ClickHouse
def get_clickhouse_client():
    return Client(host='localhost', user='default', password='')

def get_clickhouse_disk_usage():
    client = get_clickhouse_client()
    result = client.execute("SELECT sum(bytes) FROM system.parts WHERE active")
    if result and result[0][0]:
        return result[0][0] / (1024**3)
    return 0

def get_clickhouse_row_count():
    client = get_clickhouse_client()
    result = client.execute("SELECT count(*) FROM orders")
    return result[0][0] if result else 0

# Kafka committed lag (without joining the production consumer group)
def get_consumer_lag(
    consumer_group='orders_consumer_group',
    topic='orders_topic',
    bootstrap_servers='localhost:29092'
):
    """
    Read committed consumer lag without joining the monitored group.
    Lag = log end offset - committed consumer offset.
    """
    admin = None
    probe = None
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='consumer-lag-monitor'
        )
        # No group_id: this client does not join a consumer group or trigger rebalance.
        probe = KafkaConsumer(
            bootstrap_servers=bootstrap_servers,
            client_id='consumer-lag-probe',
            enable_auto_commit=False
        )
        partition_ids = probe.partitions_for_topic(topic)
        if not partition_ids:
            logging.warning("No partitions found for topic %s", topic)
            return -1
        partitions = [
            TopicPartition(topic, partition)
            for partition in sorted(partition_ids)
        ]
        # Read committed offsets of the actual production consumer group.
        committed_offsets = admin.list_consumer_group_offsets(
            consumer_group,
            partitions=partitions
        )
        end_offsets = probe.end_offsets(partitions)
        beginning_offsets = probe.beginning_offsets(partitions)
        total_lag = 0
        for tp in partitions:
            metadata = committed_offsets.get(tp)
            if metadata is None or metadata.offset < 0:
                # Production consumer uses auto_offset_reset='earliest'.
                current_offset = beginning_offsets[tp]
            else:
                current_offset = max(
                    beginning_offsets[tp],
                    min(metadata.offset, end_offsets[tp])
                )
            partition_lag = max(0, end_offsets[tp] - current_offset)
            total_lag += partition_lag
        return total_lag
    except Exception:
        logging.exception("Failed to read lag for consumer group %s", consumer_group)
        return -1
    finally:
        if probe is not None:
            probe.close()
        if admin is not None:
            admin.close()

# Plotting
def plot_latency_rps(results, output_file='latency_rps.html'):
    df = pd.DataFrame(results)
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(go.Scatter(x=df['users'], y=df['rps'], name='RPS', mode='lines+markers'), secondary_y=False)
    fig.add_trace(go.Scatter(x=df['users'], y=df['p95'], name='p95 latency (ms)', mode='lines+markers'), secondary_y=True)
    fig.update_layout(title='API Performance: RPS vs Latency', xaxis_title='Users', template='plotly_white')
    fig.update_yaxes(title_text='RPS', secondary_y=False)
    fig.update_yaxes(title_text='Latency (ms)', secondary_y=True)
    fig.write_html(output_file)
