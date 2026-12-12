"""Remove what an integration scenario created (in the Spark container), pass or fail.

Scenarios call this from `finally`, so no run leaves anything in the shared catalog, Kafka or the
checkpoint volume. (Earlier versions cleaned up only after a pass: three failed runs on 26 Nov
left their namespaces, DLQ topics and checkpoints behind, F46.) The failure's traceback and the
printed output are the evidence; rerun a scenario by hand to look at its tables.

Every step is best-effort: a run can fail before it has created the namespace, topic or
checkpoint, and one failed step must not skip the rest. If a step fails, this raises at the end;
an exception from the scenario itself stays visible as the context of that error.
"""

import shutil


def remove_scenario(spark, namespace: str, topic: str | None, checkpoint: str | None) -> None:
    errors = []

    def attempt(step, action):
        try:
            action()
        except Exception as exc:  # noqa: BLE001 (report every failed step, then raise once)
            errors.append(f"{step}: {exc}")

    for query in spark.streams.active:  # a timed-out query would still be writing
        attempt(f"stop query {query.id}", query.stop)
    if spark.catalog.databaseExists(namespace):
        for row in spark.sql(f"SHOW TABLES IN {namespace}").collect():
            table = f"{namespace}.{row.tableName}"  # plain DROP: Lakekeeper deletes the files
            attempt(f"drop {table}", lambda t=table: spark.sql(f"DROP TABLE IF EXISTS {t}"))
        attempt(f"drop {namespace}", lambda: spark.sql(f"DROP NAMESPACE IF EXISTS {namespace}"))
    if topic:
        attempt(f"delete topic {topic}", lambda: _delete_topic(topic))
    if checkpoint:
        attempt(f"remove {checkpoint}", lambda: shutil.rmtree(checkpoint, ignore_errors=True))
    if errors:
        raise RuntimeError("scenario cleanup incomplete: " + "; ".join(errors))


def _delete_topic(topic: str) -> None:
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": "redpanda:9092"})
    try:
        admin.delete_topics([topic])[topic].result()
    except KafkaException as exc:  # the run failed before creating it
        if exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
            raise
