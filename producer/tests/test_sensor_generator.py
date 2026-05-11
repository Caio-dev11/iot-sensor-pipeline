import pytest
import sys
import os

# Isso diz ao Python onde encontrar o sensor_generator.py
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from sensor_generator import (
    classify_status,
    generate_reading,
    generate_batch,
    SENSOR_IDS,
    SENSOR_TYPES,
)


# ── Testes de classify_status ─────────────────────────────────────

def test_status_normal():
    """Valor abaixo do limite deve retornar normal."""
    assert classify_status(20.0, 35.0, 45.0) == "normal"


def test_status_warning():
    """Valor entre warning e critical deve retornar warning."""
    assert classify_status(38.0, 35.0, 45.0) == "warning"


def test_status_critical():
    """Valor acima do limite critical deve retornar critical."""
    assert classify_status(50.0, 35.0, 45.0) == "critical"


def test_status_exato_no_limite_warning():
    """Valor exatamente no limite warning deve ser warning, não normal."""
    assert classify_status(35.0, 35.0, 45.0) == "warning"


# ── Testes de generate_reading ────────────────────────────────────

def test_generate_reading_tem_todos_os_campos():
    """A leitura gerada deve conter todos os campos obrigatórios."""
    campos_obrigatorios = [
        "sensor_id", "timestamp", "sensor_type",
        "value", "unit", "status", "battery_level",
        "zone", "lat", "lon", "firmware",
    ]
    reading = generate_reading(SENSOR_IDS[0])
    for campo in campos_obrigatorios:
        assert campo in reading, f"Campo '{campo}' ausente na leitura"


def test_generate_reading_sensor_type_valido():
    """O tipo de sensor gerado deve ser um dos tipos conhecidos."""
    reading = generate_reading(SENSOR_IDS[0])
    assert reading["sensor_type"] in SENSOR_TYPES


def test_generate_reading_value_nao_negativo():
    """O valor do sensor nunca deve ser negativo."""
    for _ in range(100):  # testa 100 vezes por ser aleatório
        reading = generate_reading(SENSOR_IDS[0])
        assert reading["value"] >= 0.0


def test_generate_reading_battery_entre_0_e_100():
    """Nível de bateria deve estar entre 0 e 100."""
    reading = generate_reading(SENSOR_IDS[0])
    assert 0.0 <= reading["battery_level"] <= 100.0


def test_generate_reading_status_valido():
    """Status deve ser um dos três valores possíveis."""
    reading = generate_reading(SENSOR_IDS[0])
    assert reading["status"] in ["normal", "warning", "critical"]


# ── Testes de generate_batch ──────────────────────────────────────

def test_generate_batch_retorna_50_leituras():
    """O batch deve ter exatamente uma leitura por sensor (50)."""
    batch = generate_batch()
    assert len(batch) == 50


def test_generate_batch_todos_sensores_presentes():
    """Cada sensor_id deve aparecer exatamente uma vez no batch."""
    batch = generate_batch()
    ids_no_batch = [r["sensor_id"] for r in batch]
    for sid in SENSOR_IDS:
        assert sid in ids_no_batch