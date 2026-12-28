"""Read transactions from Kafka, score each with the API, and publish alerts for fraud."""

import json
import logging
import os
import signal
import time

import requests
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
API_URL = os.environ.get("API_URL", "http://127.0.0.1:8000")
INPUT_TOPIC = "transactions"
ALERT_TOPIC = "alerts"
DEAD_LETTER_TOPIC = "transactions.DLT"
RETRY_DELAYS = (1, 2, 4)  # seconds to wait before each retry
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8001"))

MESSAGES = Counter("needle_consumer_messages", "Messages handled", ["outcome"])
RETRIES = Counter("needle_consumer_retries", "Scoring calls that were retried")
LAG = Gauge("needle_consumer_lag", "Messages waiting to be read", ["partition"])
for outcome in ("legitimate", "alert", "dead_letter"):
    MESSAGES.labels(outcome)

log = logging.getLogger("consumer")


class BadMessage(Exception):
    """This message can't be processed, so it belongs on the dead-letter topic."""


def score(payload, session, api_url):
    """Return an alert for a flagged transaction, or None for a legitimate one."""
    try:
        transaction = json.loads(payload)
        transaction_id, features = transaction["id"], transaction["features"]
    except (ValueError, KeyError, TypeError) as error:
        raise BadMessage(f"unreadable message: {error!r}") from error

    response = session.post(f"{api_url}/score", json=features, timeout=5)
    # A 4xx means the request itself is wrong, so sending it again won't help.
    if 400 <= response.status_code < 500:
        raise BadMessage(f"API rejected it: {response.status_code} {response.text[:200]}")
    response.raise_for_status()
    result = response.json()
    if not result["is_fraud"]:
        return None
    return {"id": transaction_id, "score": result["score"]}


def api_unavailable(error):
    """True if the API is down or unreachable, rather than failing on this one message."""
    if isinstance(error, (requests.ConnectionError, requests.Timeout)):
        return True
    return error.response is not None and error.response.status_code in (502, 503, 504)


def score_with_retries(payload, session, api_url, sleep=time.sleep):
    """Retry temporary failures, waiting longer each time."""
    for delay in (*RETRY_DELAYS, None):
        try:
            return score(payload, session, api_url)
        except requests.RequestException as error:
            if delay is not None:
                log.warning("scoring failed, retrying in %ss: %s", delay, error)
                RETRIES.inc()
                sleep(delay)
            elif api_unavailable(error):
                # Don't dead-letter good transactions because of an outage: stop without
                # marking this one done, so it is read again after the restart.
                raise
            else:
                raise BadMessage(f"still failing after retries: {error}") from error


def publish(producer, topic, key, value, headers=None):
    """Send a message and wait until the broker confirms it."""
    errors = []
    producer.produce(
        topic,
        key=key,
        value=value,
        headers=headers,
        on_delivery=lambda error, _: error and errors.append(error),
    )
    if producer.flush(10) or errors:
        raise RuntimeError(f"Could not publish to {topic}: {errors or 'timed out'}")


def record_lag(consumer, message):
    """Note how far behind the end of its partition this message was."""
    partition = TopicPartition(message.topic(), message.partition())
    # "cached" uses what the consumer already knows, without asking the broker.
    _, end = consumer.get_watermark_offsets(partition, cached=True)
    if end >= 0:
        LAG.labels(str(message.partition())).set(max(end - message.offset() - 1, 0))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "scorer",
            "auto.offset.reset": "earliest",
            # Mark a message as done ourselves, only after it has been handled.
            "enable.auto.offset.store": False,
        }
    )
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})

    running = True

    def stop(*_):
        nonlocal running
        running = False

    # "docker stop" sends SIGTERM: finish the current message, then leave cleanly.
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    start_http_server(METRICS_PORT)  # serves /metrics from a background thread
    processed = alerts = dead = 0
    # After a rebalance, forget partitions that may now belong to another consumer.
    consumer.subscribe([INPUT_TOPIC], on_revoke=lambda *_: LAG.clear())
    try:
        with requests.Session() as session:  # reuses the connection to the API
            while running:
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())

                try:
                    alert = score_with_retries(message.value(), session, API_URL)
                except BadMessage as error:
                    # Keep the original bytes so it can be inspected and sent again.
                    publish(
                        producer,
                        DEAD_LETTER_TOPIC,
                        message.key(),
                        message.value(),
                        headers={"error": str(error)},
                    )
                    dead += 1
                    MESSAGES.labels("dead_letter").inc()
                    log.warning("DEAD-LETTER key=%s: %s", message.key(), error)
                else:
                    MESSAGES.labels("alert" if alert else "legitimate").inc()
                    if alert:
                        publish(producer, ALERT_TOPIC, alert["id"], json.dumps(alert))
                        alerts += 1
                        log.info("ALERT %s score=%.3f", alert["id"], alert["score"])
                consumer.store_offsets(message)
                record_lag(consumer, message)

                processed += 1
                if processed % 1000 == 0:
                    log.info("processed=%d alerts=%d dead=%d", processed, alerts, dead)
    finally:
        log.info("stopping: processed=%d alerts=%d dead=%d", processed, alerts, dead)
        consumer.close()


if __name__ == "__main__":
    main()
