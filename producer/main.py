import json
import time
import logging
import os
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable
from sensor_generator import generate_batch

load_dotenv()

# Configuração de logs — aparece no terminal com hora, nível e mensagem
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC           = os.getenv("KAFKA_TOPIC", "iot-sensors")
INTERVAL        = float(os.getenv("INTERVAL_SECONDS", "0.5"))


def create_producer(retries: int = 10, delay: int = 5) -> KafkaProducer:
    """
    Tenta conectar no Kafka várias vezes antes de desistir.
    Necessário porque o Kafka demora alguns segundos para iniciar.
    """
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",           # aguarda confirmação de todos os brokers
                retries=5,            # tenta reenviar em caso de falha
                linger_ms=10,         # agrupa mensagens em micro-batches
                compression_type="gzip",
            )
            log.info(f"Conectado ao Kafka em {KAFKA_BOOTSTRAP}")
            return producer
        except NoBrokersAvailable:
            log.warning(f"Kafka indisponível. Tentativa {attempt}/{retries}. Aguardando {delay}s...")
            time.sleep(delay)

    raise RuntimeError("Não foi possível conectar ao Kafka após várias tentativas.")


def on_send_error(exc):
    """Callback chamado quando uma mensagem falha ao ser enviada."""
    log.error(f"Erro ao enviar mensagem: {exc}")


def run():
    producer = create_producer()
    total_sent = 0

    log.info(f"Iniciando envio para o tópico '{TOPIC}' a cada {INTERVAL}s...")

    try:
        while True:
            readings = generate_batch()  # 50 leituras por ciclo

            for reading in readings:
                producer.send(
                    TOPIC,
                    value=reading,
                    key=reading["sensor_id"].encode("utf-8"),  # chave = sensor_id
                ).add_errback(on_send_error)

            producer.flush()  # garante que tudo foi enviado antes de dormir
            total_sent += len(readings)

            log.info(f"Enviadas {len(readings)} leituras | Total: {total_sent}")
            time.sleep(INTERVAL)

    except KeyboardInterrupt:
        log.info("Producer encerrado pelo usuário.")
    finally:
        producer.close()
        log.info("Conexão com Kafka encerrada.")


if __name__ == "__main__":
    run()