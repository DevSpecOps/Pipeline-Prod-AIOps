import time
import sys
import os
import signal
sys.path.append(os.path.dirname(__file__))
from utils import setup_logger, get_consumer_lag, stop_container, start_container

logger = setup_logger('consumer_lag', 'consumer_lag.log')

running = True

def signal_handler(sig, frame):
    global running
    logger.info("Interrupt received, stopping test...")
    running = False

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

def test_consumer_lag(
    stop_time=60,
    recovery_time=120,
    bootstrap_servers='localhost:29092',
    consumer_group='orders_consumer_group'
):
    logger.info(f"Starting consumer lag test: stop for {stop_time}s, recover for {recovery_time}s")

    baseline_lag = get_consumer_lag(
        consumer_group=consumer_group,
        topic='orders_topic',
        bootstrap_servers=bootstrap_servers
    )
    if baseline_lag < 0:
        logger.error("Cannot determine baseline lag")
        return

    recovery_threshold = baseline_lag + 1
    logger.info(f"Baseline committed lag: {baseline_lag} (recovery threshold <= {recovery_threshold})")

    logger.info("Stopping consumer container...")
    if not stop_container('pipeline-prod-aiops-consumer-1'):
        logger.error("Failed to stop consumer")
        return

    logger.info(f"Waiting {stop_time}s for lag to accumulate...")
    lag_history = []
    test_start = time.time()
    while running and (time.time() - test_start) < stop_time:
        lag = get_consumer_lag(
            consumer_group=consumer_group,
            topic='orders_topic',
            bootstrap_servers=bootstrap_servers
        )
        if lag >= 0:
            elapsed = time.time() - test_start
            lag_history.append((elapsed, 'stopped', lag))
            logger.info(f"[Stopped] Elapsed: {elapsed:.0f}s, Committed Lag: {lag}")
        time.sleep(5)

    logger.info("Starting consumer container...")
    if not start_container('pipeline-prod-aiops-consumer-1'):
        logger.error("Failed to start consumer")
        return

    logger.info("Monitoring consumer recovery...")
    start_recovery = time.time()
    consecutive_recovered = 0
    while running and (time.time() - start_recovery) < recovery_time:
        lag = get_consumer_lag(
            consumer_group=consumer_group,
            topic='orders_topic',
            bootstrap_servers=bootstrap_servers
        )
        if lag < 0:
            logger.warning("Unable to retrieve consumer lag")
            time.sleep(5)
            continue

        elapsed = time.time() - test_start
        recovery_elapsed = time.time() - start_recovery
        lag_history.append((elapsed, 'recovering', lag))
        logger.info(f"[Recovering] Recovery time: {recovery_elapsed:.0f}s, Committed Lag: {lag}")

        if lag <= recovery_threshold:
            consecutive_recovered += 1
            if consecutive_recovered >= 3:
                logger.info(
                    "Consumer recovered to baseline (3 consecutive checks): lag=%s, baseline=%s",
                    lag,
                    baseline_lag
                )
                break
        else:
            consecutive_recovered = 0

        time.sleep(5)

    if lag_history:
        import pandas as pd
        import plotly.graph_objects as go
        df = pd.DataFrame(lag_history, columns=['time', 'phase', 'lag'])
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=df['time'], y=df['lag'], name='Committed Lag', mode='lines+markers'))
        fig.update_layout(
            title=f'Committed Consumer Lag Accumulation & Recovery: {consumer_group}',
            xaxis_title='Test Time (s)',
            yaxis_title='Committed Lag (messages)',
            template='plotly_white'
        )
        fig.write_html('consumer_lag_results.html')
        logger.info("Results saved to consumer_lag_results.html")
    else:
        logger.warning("No data collected")

if __name__ == "__main__":
    test_consumer_lag()