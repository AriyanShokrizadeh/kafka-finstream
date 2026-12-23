from demo.common import complete, event_ids, execute, publish, sql


def scenario(run):
    publish(run)
    complete(run)
    query = f"""
        SELECT account_id, partition_id, sequence, offset_id
        FROM results
        WHERE role = 'analytics' AND event_id IN ({event_ids(run, 100)})
        ORDER BY account_id, offset_id
    """
    accounts = {}
    for line in sql(query).splitlines():
        account, partition, sequence, offset = line.split("|")
        accounts.setdefault(account, []).append(
            (int(partition), int(sequence), int(offset))
        )

    if len(accounts) != 10:
        raise AssertionError("Expected ten accounts")
    for records in accounts.values():
        partitions = {partition for partition, _, _ in records}
        sequences = [sequence for _, sequence, _ in records]
        if len(partitions) != 1 or sequences != list(range(10)):
            raise AssertionError("Ordering failed")

    return {"accounts": accounts}


if __name__ == "__main__":
    raise SystemExit(0 if execute("04_partition_ordering", scenario) else 1)
