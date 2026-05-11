import os
import logging
from dotenv import load_dotenv
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Variáveis de ambiente ─────────────────────────────────────────

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC           = os.getenv("KAFKA_TOPIC", "iot-sensors")
CHECKPOINT_DIR  = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints")
PG_HOST         = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT         = os.getenv("POSTGRES_PORT", "5432")
PG_DB           = os.getenv("POSTGRES_DB", "iotdb")
PG_USER         = os.getenv("POSTGRES_USER", "iotuser")
PG_PASS         = os.getenv("POSTGRES_PASSWORD", "iotpass")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPS = {
    "user":   PG_USER,
    "password": PG_PASS,
    "driver": "org.postgresql.Driver",
}

# ── Schema dos dados ──────────────────────────────────────────────
# Definimos o schema explicitamente ao invés de deixar o Spark inferir.
# Isso é mais rápido e evita erros silenciosos de tipo errado.

SENSOR_SCHEMA = StructType([
    StructField("sensor_id",     StringType(),    False),
    StructField("timestamp",     StringType(),    False),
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


def create_spark_session() -> SparkSession:
    """
    Cria a SparkSession com os pacotes necessários.
    Os pacotes são baixados automaticamente pelo Spark na primeira execução.
    - spark-sql-kafka: integração Spark <-> Kafka
    - postgresql jdbc: driver para escrever no PostgreSQL
    """
    return (
        SparkSession.builder
        .appName(os.getenv("SPARK_APP_NAME", "IoTSensorPipeline"))
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.postgresql:postgresql:42.6.0")
        .config("spark.sql.shuffle.partitions", "4")
        # shuffle.partitions padrão é 200 — muito alto para nosso volume.
        # 4 é suficiente para desenvolvimento local.
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession) -> DataFrame:
    """
    Lê o stream do Kafka como um DataFrame contínuo.
    Cada linha tem: key, value, topic, partition, offset, timestamp...
    O campo 'value' é bytes — precisamos converter para string e depois JSON.
    """
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        # failOnDataLoss=false: se o Kafka deletar mensagens antigas
        # (retenção padrão 7 dias), o Spark não para — só avisa.
        .load()
    )


def parse_stream(raw_df: DataFrame) -> DataFrame:
    """
    Converte o campo 'value' (bytes) em colunas tipadas.
    
    Fluxo:
    bytes -> string -> JSON -> colunas individuais -> timestamp real
    """
    return (
        raw_df
        .select(
            F.from_json(
                F.col("value").cast("string"),
                SENSOR_SCHEMA
            ).alias("data")
        )
        .select("data.*")
        # Converte o timestamp de string ISO para TimestampType real
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        # Remove leituras com campos obrigatórios nulos
        .filter(
            F.col("sensor_id").isNotNull() &
            F.col("timestamp").isNotNull() &
            F.col("value").isNotNull()
        )
    )


def write_raw_to_postgres(batch_df: DataFrame, batch_id: int):
    """
    Escreve os dados brutos no PostgreSQL.
    Chamada pelo foreachBatch a cada micro-batch do Spark.
    
    O 'batch_id' é gerado pelo Spark — útil para logs de debug.
    """
    count = batch_df.count()
    if count == 0:
        return

    log.info(f"[Batch {batch_id}] Gravando {count} leituras brutas...")

    (
        batch_df
        .select(
            "sensor_id", "timestamp", "sensor_type",
            "value", "unit", "status", "battery_level",
            "zone", "lat", "lon", "firmware"
        )
        .write
        .jdbc(url=JDBC_URL, table="sensor_readings_raw",
              mode="append", properties=JDBC_PROPS)
    )

    log.info(f"[Batch {batch_id}] Leituras brutas gravadas com sucesso.")


def write_aggregations_to_postgres(batch_df: DataFrame, batch_id: int):
    """
    Calcula agregações por sensor em janela de 5 minutos
    e grava na tabela sensor_aggregations.
    
    Watermark de 10 minutos: o Spark aceita dados com até 10 min
    de atraso antes de descartar. Evita janelas incompletas por
    mensagens que chegam fora de ordem.
    """
    agg_df = (
        batch_df
        .withWatermark("timestamp", "10 minutes")
        .groupBy(
            F.window(F.col("timestamp"), "5 minutes"),
            F.col("sensor_id"),
            F.col("sensor_type"),
        )
        .agg(
            F.avg("value").alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.count("*").alias("reading_count"),
        )
        .select(
            F.col("sensor_id"),
            F.col("sensor_type"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.round("avg_value", 2).alias("avg_value"),
            F.round("min_value", 2).alias("min_value"),
            F.round("max_value", 2).alias("max_value"),
            F.col("reading_count"),
        )
    )

    count = agg_df.count()
    if count == 0:
        return

    log.info(f"[Batch {batch_id}] Gravando {count} agregações...")

    (
        agg_df.write
        .jdbc(url=JDBC_URL, table="sensor_aggregations",
              mode="append", properties=JDBC_PROPS)
    )


def write_alerts_to_postgres(batch_df: DataFrame, batch_id: int):
    """
    Filtra apenas leituras críticas (warning ou critical)
    e grava na tabela de alertas.
    """
    alerts_df = batch_df.filter(
        F.col("status").isin(["warning", "critical"])
    )

    count = alerts_df.count()
    if count == 0:
        return

    log.info(f"[Batch {batch_id}] Gravando {count} alertas...")

    (
        alerts_df
        .select("sensor_id", "timestamp", "sensor_type",
                "value", "status", "zone")
        .write
        .jdbc(url=JDBC_URL, table="sensor_alerts",
              mode="append", properties=JDBC_PROPS)
    )


def process_batch(batch_df: DataFrame, batch_id: int):
    """
    Função central chamada pelo Spark a cada micro-batch.
    Chama as três funções de escrita em sequência.
    Se uma falhar, loga o erro mas não para as outras.
    """
    try:
        write_raw_to_postgres(batch_df, batch_id)
    except Exception as e:
        log.error(f"[Batch {batch_id}] Erro ao gravar raw: {e}")

    try:
        write_aggregations_to_postgres(batch_df, batch_id)
    except Exception as e:
        log.error(f"[Batch {batch_id}] Erro ao gravar agregações: {e}")

    try:
        write_alerts_to_postgres(batch_df, batch_id)
    except Exception as e:
        log.error(f"[Batch {batch_id}] Erro ao gravar alertas: {e}")