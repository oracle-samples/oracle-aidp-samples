"""DeltaStorage against a real local Delta Lake session.

The mocked tests in ``test_spark_storages.py`` pin the writer calls;
these check what Spark actually does with them:

* a batch whose optional columns are all ``None`` (a collection-only
  write) must not fail type inference;
* appends must land in the ``USING DELTA`` table even though open-source
  Spark's ``spark.sql.sources.default`` is Parquet;
* TIMESTAMP columns must be stored as timestamps.

Skips when pyspark or delta-spark is not installed.
"""

from __future__ import annotations

import time
from datetime import datetime

import pytest


def _delta_classes_loaded(spark) -> bool:
    try:
        spark._jvm.java.lang.Class.forName(
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            False,
            spark._jvm.java.lang.Thread.currentThread().getContextClassLoader(),
        )
        return True
    except Exception:
        return False


@pytest.fixture(scope="module")
def delta_spark():
    """Delta-enabled SparkSession (see test_details_json_roundtrip for why
    any active session is stopped first: getOrCreate() would otherwise
    reuse it and drop the Delta configs)."""
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()

    builder = (
        SparkSession.builder
        .master("local[1]")
        .appName("qualifire-delta-storage-real")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    try:
        s = configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception as e:
        pytest.skip(f"delta-spark session unavailable: {e}")
    # The Delta jars only load when this session starts the JVM. If an
    # earlier module in the same pytest process already started it
    # without them, the catalog class is missing; skip rather than fail.
    if not _delta_classes_loaded(s):
        s.stop()
        pytest.skip(
            "Delta classes are not on the running JVM's classpath (a "
            "non-Delta SparkSession started it earlier in this process); "
            "run this module on its own"
        )
    yield s
    s.stop()


@pytest.fixture
def storage(delta_spark):
    from qualifire.storage.delta_storage import DeltaStorage

    table = f"qf_delta_storage_real_{time.monotonic_ns()}"
    s = DeltaStorage(spark=delta_spark, table=table)
    s.initialize()
    yield s
    delta_spark.sql(f"DROP TABLE IF EXISTS {table}")


def _collection_row(run_id: str, value: float) -> dict:
    """A collection-only row: every validation / notification column is None."""
    return {
        "run_id": run_id,
        "run_timestamp": "2026-01-02T03:04:05",
        "owner": "o", "bu": "b", "dataset_name": "ds",
        "table_name": "t", "metric_name": "row_count",
        "metric_value": value, "collection_type": "aggregation",
        "record_type": "collection",
        "collected_at": datetime(2026, 1, 2, 3, 4, 6),
        "partition_ts": "2026-01-02T00:00:00",
    }


def test_default_source_is_not_delta(delta_spark):
    """Guard the premise: the format bug only shows when the session's
    default source is not Delta."""
    assert delta_spark.conf.get("spark.sql.sources.default") != "delta"


def test_all_null_optional_columns_append(storage, delta_spark):
    storage.write_results([_collection_row("r1", 10.0)])
    storage.write_results([_collection_row("r2", 12.0)])

    rows = delta_spark.table(storage._table).orderBy("run_id").collect()
    assert [r.run_id for r in rows] == ["r1", "r2"]
    assert [r.metric_value for r in rows] == [10.0, 12.0]
    assert rows[0].validation_status is None
    assert rows[0].notification_channel is None
    assert rows[0].is_active == "true"


def test_timestamps_are_stored_typed(storage, delta_spark):
    storage.write_results([_collection_row("r1", 10.0)])

    types = dict(delta_spark.table(storage._table).dtypes)
    assert types["run_timestamp"] == "timestamp"
    assert types["partition_ts"] == "timestamp"
    row = delta_spark.table(storage._table).first()
    assert row.run_timestamp == datetime(2026, 1, 2, 3, 4, 5)
    assert row.collected_at == datetime(2026, 1, 2, 3, 4, 6)


def test_written_rows_are_readable_as_history(storage):
    storage.write_results([_collection_row("r1", 10.0)])

    history = storage.read_metric_history(table_name="t", metric_name="row_count")
    assert [h["metric_value"] for h in history] == [10.0]
