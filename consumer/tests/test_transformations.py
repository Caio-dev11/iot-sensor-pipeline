import pytest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import datetime


# ── Fixture: SparkSession compartilhada entre todos os testes ─────
# Criamos uma SparkSession de teste uma vez só — é pesado criar várias.

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .appName("IoTTests")
        .master("local[1]")   # roda localmente com 1 thread
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ── Schema para os testes ─────────────────────────────────────────

TEST_SCHEMA = StructType([
    StructField("sensor_id",     StringType(),    False),
    StructField("timestamp",     TimestampType(), False),
    StructField("sensor_type",   StringType(),    False),
    StructField("value",         DoubleType(),    False),
    StructField("unit",          StringType(),    False),
    StructField("status",        StringType(),    False),
    StructField("battery_level", DoubleType(),    True),
    StructField("zone",          StringType(),    True),
    StructField("lat",           DoubleType(),    True),
    StructField("lon",           DoubleType(),    True),
    StructField("firmware",      StringType(),    True),
])


def make_df(spark, rows):
    """Helper: cria um DataFrame de teste a partir de uma lista de dicts."""
    return spark.createDataFrame(rows, schema=TEST_SCHEMA)


def ts(s):
    """Helper: converte string em timestamp."""
    return datetime.datetime.fromisoformat(s)


# ── Testes ────────────────────────────────────────────────────────

def test_filter_remove_status_normal(spark):
    """Apenas leituras warning/critical devem passar pelo filtro de alertas."""
    rows = [
        ("sensor-1", ts("2024-01-01T10:00:00"), "temperature", 22.0, "celsius", "normal",   100.0, "zona-A", -25.0, -49.0, "v1.0"),
        ("sensor-2", ts("2024-01-01T10:00:00"), "temperature", 38.0, "celsius", "warning",  100.0, "zona-A", -25.0, -49.0, "v1.0"),
        ("sensor-3", ts("2024-01-01T10:00:00"), "temperature", 50.0, "celsius", "critical", 100.0, "zona-A", -25.0, -49.0, "v1.0"),
    ]
    df = make_df(spark, rows)
    alerts = df.filter(F.col("status").isin(["warning", "critical"]))
    assert alerts.count() == 2


def test_filter_mantem_apenas_alertas(spark):
    """Status normal não deve aparecer na tabela de alertas."""
    rows = [
        ("sensor-1", ts("2024-01-01T10:00:00"), "humidity", 60.0, "%", "normal", 90.0, "zona-B", -25.0, -49.0, "v1.0"),
    ]
    df = make_df(spark, rows)
    alerts = df.filter(F.col("status").isin(["warning", "critical"]))
    assert alerts.count() == 0


def test_aggregation_avg(spark):
    """A média calculada deve ser correta."""
    rows = [
        ("sensor-1", ts("2024-01-01T10:00:00"), "temperature", 20.0, "celsius", "normal", 100.0, "zona-A", -25.0, -49.0, "v1.0"),
        ("sensor-1", ts("2024-01-01T10:01:00"), "temperature", 30.0, "celsius", "normal", 100.0, "zona-A", -25.0, -49.0, "v1.0"),
        ("sensor-1", ts("2024-01-01T10:02:00"), "temperature", 40.0, "celsius", "normal", 100.0, "zona-A", -25.0, -49.0, "v1.0"),
    ]
    df = make_df(spark, rows)
    agg = df.groupBy("sensor_id", "sensor_type").agg(
        F.avg("value").alias("avg_value")
    )
    result = agg.collect()[0]["avg_value"]
    assert result == 30.0


def test_aggregation_min_max(spark):
    """Min e max devem identificar corretamente os extremos."""
    rows = [
        ("sensor-1", ts("2024-01-01T10:00:00"), "co2", 300.0, "ppm", "normal", 95.0, "zona-A", -25.0, -49.0, "v2.0"),
        ("sensor-1", ts("2024-01-01T10:01:00"), "co2", 900.0, "ppm", "warning", 95.0, "zona-A", -25.0, -49.0, "v2.0"),
        ("sensor-1", ts("2024-01-01T10:02:00"), "co2", 600.0, "ppm", "normal", 95.0, "zona-A", -25.0, -49.0, "v2.0"),
    ]
    df = make_df(spark, rows)
    agg = df.groupBy("sensor_id").agg(
        F.min("value").alias("min_value"),
        F.max("value").alias("max_value"),
    )
    row = agg.collect()[0]
    assert row["min_value"] == 300.0
    assert row["max_value"] == 900.0


def test_null_filter_remove_sensor_id_nulo(spark):
    """Leituras com sensor_id nulo devem ser descartadas."""
    rows = [
        ("sensor-1", ts("2024-01-01T10:00:00"), "vibration", 0.5, "m/s2", "normal", 80.0, "zona-A", -25.0, -49.0, "v1.0"),
    ]
    df = make_df(spark, rows)

    # Simula chegada de linha com sensor_id nulo adicionando manualmente
    from pyspark.sql.types import Row
    null_row = spark.createDataFrame(
        [(None, ts("2024-01-01T10:00:00"), "vibration", 0.5, "m/s2", "normal", 80.0, "zona-A", -25.0, -49.0, "v1.0")],
        schema=TEST_SCHEMA
    )
    combined = df.union(null_row)
    filtered = combined.filter(F.col("sensor_id").isNotNull())
    assert filtered.count() == 1