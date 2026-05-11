import uuid
import random
from datetime import datetime, timezone
from faker import Faker

fake = Faker("pt_BR")

# 50 sensores fixos criados uma vez — simula sensores reais com ID permanente
SENSOR_IDS = [str(uuid.uuid4()) for _ in range(50)]

SENSOR_TYPES = ["temperature", "humidity", "pressure", "co2", "vibration"]

# Configurações de cada tipo: (unidade, média, desvio_padrão, limite_warning, limite_critical)
SENSOR_CONFIG = {
    "temperature": ("celsius",  22.0, 5.0,  35.0, 45.0),
    "humidity":    ("%",        60.0, 15.0, 85.0, 95.0),
    "pressure":    ("hPa",     1013.0, 10.0, 1040.0, 1060.0),
    "co2":         ("ppm",      400.0, 80.0, 800.0, 1000.0),
    "vibration":   ("m/s2",     0.5,  0.3,  2.0,   4.0),
}

ZONES = [
    "zona-industrial-A",
    "zona-industrial-B",
    "sala-servidores",
    "almoxarifado",
    "area-externa",
]


def classify_status(value: float, warning_limit: float, critical_limit: float) -> str:
    """Classifica a leitura como normal, warning ou critical."""
    if value >= critical_limit:
        return "critical"
    elif value >= warning_limit:
        return "warning"
    else:
        return "normal"


def generate_reading(sensor_id: str) -> dict:
    """Gera uma leitura simulada para um sensor específico."""
    sensor_type = random.choice(SENSOR_TYPES)
    unit, mean, std, warn_limit, crit_limit = SENSOR_CONFIG[sensor_type]

    # Distribuição normal — simula variações reais de sensores
    value = round(random.gauss(mean, std), 2)

    # Garante que o valor não seja negativo
    value = max(0.0, value)

    status = classify_status(value, warn_limit, crit_limit)

    return {
        "sensor_id":     sensor_id,
        "timestamp":     datetime.now(timezone.utc).isoformat(),
        "sensor_type":   sensor_type,
        "value":         value,
        "unit":          unit,
        "status":        status,
        "battery_level": round(random.uniform(20.0, 100.0), 1),
        "zone":          random.choice(ZONES),
        "lat":           float(fake.latitude()),
        "lon":           float(fake.longitude()),
        "firmware":      random.choice(["v1.0.0", "v1.1.0", "v2.0.0", "v2.1.0"]),
    }


def generate_batch() -> list[dict]:
    """Gera uma leitura para cada um dos 50 sensores."""
    return [generate_reading(sid) for sid in SENSOR_IDS]