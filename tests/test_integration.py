import os
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.events import validate

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"),
    reason="Requires a dedicated PostgreSQL test database",
)


def test_duplicate_result_is_idempotent():
    import psycopg

    from app import database
    from app.processing import process_fraud
    from app.producer import generate

    dsn = os.environ["TEST_DATABASE_URL"]
    database.initialize(dsn)
    event = validate(next(generate(1, 42, str(uuid4()))))

    message = Mock()
    message.topic.return_value = "financial.transactions"
    message.partition.return_value = 0
    message.offset.return_value = 0

    detail = process_fraud(event)
    assert database.save(dsn, "fraud", event, detail, message) is True
    assert database.save(dsn, "fraud", event, detail, message) is False

    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT count(*) FROM results WHERE role=%s AND event_id=%s",
            ("fraud", event["event_id"]),
        ).fetchone()

    assert row == (1,)
