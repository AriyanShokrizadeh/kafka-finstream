from unittest.mock import Mock

import pytest

from app import consumer


def test_commit_after_success(monkeypatch):
    client, message = Mock(), Mock()
    event = {"event_id": "id"}
    detail = {"suspicious": False}
    processor = Mock(return_value=detail)
    save = Mock(return_value=True)

    monkeypatch.setattr(consumer, "parse_event", Mock(return_value=event))
    monkeypatch.setattr(consumer, "save_with_retry", save)

    consumer.process_message(client, Mock(), message, "fraud", processor)

    processor.assert_called_once_with(event)
    save.assert_called_once_with("fraud", event, detail, message)
    client.commit.assert_called_once_with(message=message, asynchronous=False)


def test_no_commit_on_database_failure(monkeypatch):
    client = Mock()
    monkeypatch.setattr(consumer, "parse_event", Mock(return_value={"event_id": "id"}))
    monkeypatch.setattr(
        consumer, "save_with_retry", Mock(side_effect=RuntimeError("unavailable"))
    )

    with pytest.raises(RuntimeError, match="unavailable"):
        consumer.process_message(client, Mock(), Mock(), "fraud", Mock())

    client.commit.assert_not_called()


def test_commit_after_dlq(monkeypatch):
    client, message = Mock(), Mock()
    producer = Mock()
    dlq = Mock()
    processor = Mock()
    error = ValueError("invalid")
    monkeypatch.setattr(consumer, "parse_event", Mock(side_effect=error))
    monkeypatch.setattr(consumer, "send_dlq", dlq)

    consumer.process_message(client, producer, message, "fraud", processor)

    dlq.assert_called_once_with(producer, message, error, "fraud")
    processor.assert_not_called()
    client.commit.assert_called_once_with(message=message, asynchronous=False)


def test_no_commit_on_dlq_failure(monkeypatch):
    client = Mock()
    monkeypatch.setattr(consumer, "parse_event", Mock(side_effect=ValueError("invalid")))
    monkeypatch.setattr(
        consumer, "send_dlq", Mock(side_effect=RuntimeError("unavailable"))
    )

    with pytest.raises(RuntimeError, match="unavailable"):
        consumer.process_message(client, Mock(), Mock(), "fraud", Mock())

    client.commit.assert_not_called()
