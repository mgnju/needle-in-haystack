from unittest.mock import MagicMock

import pytest
import requests

from prometheus_client import REGISTRY

from consumer import LAG, BadMessage, publish, record_lag, score, score_with_retries

PAYLOAD = b'{"id": "tx-000001", "features": {"Amount": 1.0}}'


def api_returning(score_value, is_fraud):
    session = MagicMock()
    session.post.return_value.status_code = 200
    session.post.return_value.json.return_value = {"score": score_value, "is_fraud": is_fraud}
    return session


def test_flagged_transaction_becomes_an_alert():
    session = api_returning(0.9, True)
    assert score(PAYLOAD, session, "http://api") == {"id": "tx-000001", "score": 0.9}
    session.post.assert_called_once_with("http://api/score", json={"Amount": 1.0}, timeout=5)


def test_legitimate_transaction_gives_no_alert():
    assert score(PAYLOAD, api_returning(0.1, False), "http://api") is None


def test_unconfirmed_alert_raises():
    producer = MagicMock()
    producer.flush.return_value = 1  # one message still waiting
    with pytest.raises(RuntimeError):
        publish(producer, "alerts", "tx-000001", "{}")


@pytest.mark.parametrize("payload", [b"not json", b'{"id": "tx-1"}', None])
def test_unreadable_message_is_bad(payload):
    with pytest.raises(BadMessage):
        score(payload, MagicMock(), "http://api")


def test_rejected_request_is_not_retried():
    session = MagicMock()
    session.post.return_value.status_code = 422
    session.post.return_value.text = "Amount must be >= 0"
    with pytest.raises(BadMessage):
        score_with_retries(PAYLOAD, session, "http://api", sleep=MagicMock())
    assert session.post.call_count == 1


def test_temporary_failure_is_retried():
    session = api_returning(0.9, True)
    session.post.side_effect = [requests.ConnectionError(), session.post.return_value]
    assert score_with_retries(PAYLOAD, session, "http://api", sleep=MagicMock())["score"] == 0.9


def test_outage_is_not_dead_lettered():
    session = MagicMock()
    session.post.side_effect = requests.ConnectionError()
    sleep = MagicMock()
    with pytest.raises(requests.ConnectionError):
        score_with_retries(PAYLOAD, session, "http://api", sleep=sleep)
    assert [call.args[0] for call in sleep.call_args_list] == [1, 2, 4]


def test_repeated_server_error_is_dead_lettered():
    session = MagicMock()
    response = session.post.return_value
    response.status_code = 500
    response.raise_for_status.side_effect = requests.HTTPError(response=response)
    with pytest.raises(BadMessage):
        score_with_retries(PAYLOAD, session, "http://api", sleep=MagicMock())
    assert session.post.call_count == 4


@pytest.mark.parametrize("end, expected", [(10, 4), (-1001, None)], ids=["known", "not yet known"])
def test_lag_is_recorded_once_the_end_is_known(end, expected):
    LAG.clear()
    consumer, message = MagicMock(), MagicMock()
    message.topic.return_value, message.partition.return_value = "transactions", 0
    message.offset.return_value = 5
    consumer.get_watermark_offsets.return_value = (0, end)

    record_lag(consumer, message)

    assert REGISTRY.get_sample_value("needle_consumer_lag", {"partition": "0"}) == expected
