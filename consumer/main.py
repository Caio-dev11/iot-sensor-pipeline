import logging
import os
from dotenv import load_dotenv
from spark_consumer import (
    create_spark_session,
    read_kafka_stream,
    parse_stream,
    process_batch,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints")


def run():
    log.info("Iniciando Spark Consumer...")

    spark = create_spark_session()

    # Reduz logs internos do Spark — por padrão ele é muito verboso
    spark.sparkContext.setLogLevel("WARN")

    log.info("SparkSession criada. Conectando ao Kafka...")

    # Lê o stream cru do Kafka
    raw_stream = read_kafka_stream(spark)

    # Converte bytes -> colunas tipadas
    parsed_stream = parse_stream(raw_stream)

    log.info("Stream conectado. Iniciando processamento...")

    # writeStream é o que mantém o Consumer rodando continuamente.
    # foreachBatch chama process_batch a cada micro-lote.
    # trigger de 30s significa: processa tudo que chegou nos últimos 30s.
    # checkpointLocation salva o progresso — se o Consumer reiniciar,
    # ele sabe de onde parou e não reprocessa mensagens antigas.
    query = (
        parsed_stream
        .writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="30 seconds")
        .start()
    )

    log.info("Consumer rodando. Aguardando dados... (Ctrl+C para parar)")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        log.info("Consumer encerrado pelo usuário.")
    finally:
        query.stop()
        spark.stop()
        log.info("SparkSession encerrada.")


if __name__ == "__main__":
    run()