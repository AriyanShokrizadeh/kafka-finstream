import json

import psycopg


def initialize(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(824193)")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS results (
                role TEXT NOT NULL,
                event_id UUID NOT NULL,
                account_id TEXT NOT NULL,
                sequence BIGINT NOT NULL,
                amount NUMERIC(18, 2) NOT NULL,
                topic TEXT NOT NULL,
                partition_id INTEGER NOT NULL,
                offset_id BIGINT NOT NULL,
                emitted_at TIMESTAMPTZ NOT NULL,
                processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                detail JSONB NOT NULL,
                PRIMARY KEY (role, event_id)
            )
        """)

        conn.execute("""
            CREATE OR REPLACE VIEW financial_analytics AS
            SELECT
                account_id,
                detail->>'event_type' AS event_type,
                COUNT(*) AS transaction_count,
                SUM(amount) AS total_amount
            FROM results
            WHERE role = 'analytics'
            GROUP BY account_id, detail->>'event_type'
        """)


def save(dsn: str, role: str, event: dict, detail: dict, message) -> bool:
    query = """
        INSERT INTO results (
            role, event_id, account_id, sequence, amount,
            topic, partition_id, offset_id, emitted_at, detail, processed_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, clock_timestamp())
        ON CONFLICT (role, event_id) DO NOTHING
    """

    values = (
        role,
        event["event_id"],
        event["account_id"],
        event["sequence"],
        event["amount"],
        message.topic(),
        message.partition(),
        message.offset(),
        event["timestamp"],
        json.dumps(detail, default=str),
    )

    with psycopg.connect(dsn) as conn:
        return conn.execute(query, values).rowcount == 1
