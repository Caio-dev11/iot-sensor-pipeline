# 🌡️ IoT Sensor Pipeline

Sistema de monitoramento de sensores IoT em tempo real com Apache Kafka, Apache Spark Structured Streaming e PostgreSQL.

## 🏗️ Arquitetura de Solução
[Producer] → [Kafka] → [Spark Streaming] → [PostgreSQL]
Python+Faker   Broker    Structured Stream    3 tabelas

### Fluxo dos dados
1. O **Producer** simula 50 sensores IoT gerando leituras a cada 0,5s
2. As mensagens são publicadas no tópico `iot-sensors` do **Kafka**
3. O **Spark Consumer** lê o stream, aplica transformações e agrega por janelas de 5 minutos
4. Os dados são persistidos em 3 tabelas no **PostgreSQL**

## 🔧 Arquitetura Técnica

### Tecnologias

| Tecnologia | Versão | Função |
|---|---|---|
| Apache Kafka | 7.5.0 | Message broker — garante durabilidade das mensagens |
| Apache Spark | 3.5.0 | Processamento do stream em larga escala |
| PostgreSQL | 15 | Armazenamento persistente dos dados |
| Python | 3.11 | Linguagem do Producer e Consumer |
| Docker Compose | - | Orquestração local de todos os serviços |

### Decisões de Design

- **Kafka com 3 partições** — permite que o Spark processe 3 partições em paralelo
- **sensor_id como chave Kafka** — garante ordem cronológica por sensor na mesma partição
- **Schema explícito no Spark** — mais rápido e seguro que inferência automática
- **Watermark de 10 minutos** — tolera mensagens com atraso de rede
- **Checkpointing** — o Consumer retoma do ponto exato após reinicialização
- **3 tabelas separadas** — raw (fonte da verdade), aggregations (performance), alerts (monitoramento)

### Modelo de Dados

```sql
-- Dados brutos de cada leitura
sensor_readings_raw (
    sensor_id, timestamp, sensor_type, value, unit,
    status, battery_level, zone, lat, lon, firmware
)

-- Médias por sensor a cada 5 minutos
sensor_aggregations (
    sensor_id, sensor_type, window_start, window_end,
    avg_value, min_value, max_value, reading_count
)

-- Apenas leituras warning e critical
sensor_alerts (
    sensor_id, timestamp, sensor_type, value, status, zone
)
```

## 📋 Explicação do Case

### Producer (`producer/`)

- **`sensor_generator.py`** — gera leituras com distribuição normal (`random.gauss`) por tipo de sensor, classifica status (normal/warning/critical) baseado em thresholds, usa UUIDs fixos para simular sensores reais
- **`main.py`** — conecta ao Kafka com retry automático, publica 50 leituras a cada 0,5s usando `sensor_id` como chave para garantir ordem por partição

### Consumer (`consumer/`)

- **`spark_consumer.py`** — lê o stream do Kafka, converte JSON para DataFrame tipado, aplica watermarking e windowed aggregations, grava nas 3 tabelas via `foreachBatch`
- **`main.py`** — orquestra a SparkSession, conecta as peças e mantém o stream rodando

### Estrutura do Projeto
iot-sensor-pipeline/
├── docker-compose.yml       # Orquestração de todos os serviços
├── .env.example             # Template de variáveis de ambiente
├── producer/
│   ├── Dockerfile
│   ├── main.py              # Ponto de entrada do Producer
│   ├── sensor_generator.py  # Gerador de dados IoT simulados
│   ├── requirements.txt
│   └── tests/
│       └── test_sensor_generator.py
├── consumer/
│   ├── Dockerfile
│   ├── main.py              # Ponto de entrada do Consumer
│   ├── spark_consumer.py    # Lógica Spark Structured Streaming
│   ├── requirements.txt
│   └── tests/
│       └── test_transformations.py
└── db/
└── init.sql             # Criação automática das tabelas

## 🚀 Como Executar

### Pré-requisitos

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Git](https://git-scm.com/)

### Passo a passo

```bash
# 1. Clone o repositório
git clone https://github.com/Caio-dev11/iot-sensor-pipeline.git
cd iot-sensor-pipeline

# 2. Copie o arquivo de variáveis
cp .env.example .env

# 3. Suba todos os serviços (primeira vez demora ~5 min para baixar as imagens)
docker-compose up --build
```

### Verificar que está funcionando

Aguarde aparecer nos logs:
producer | Conectado ao Kafka em kafka:29092
producer | Enviadas 50 leituras | Total: 50

### Consultar dados no banco

Abra outro terminal e rode:

```bash
# Contagem por tabela
docker exec -it postgres psql -U iotuser -d iotdb \
  -c "SELECT COUNT(*) FROM sensor_readings_raw;"

# Estatísticas por tipo de sensor
docker exec -it postgres psql -U iotuser -d iotdb \
  -c "SELECT sensor_type, COUNT(*), ROUND(AVG(value),2) as media,
      ROUND(MIN(value),2) as minimo, ROUND(MAX(value),2) as maximo
      FROM sensor_readings_raw GROUP BY sensor_type ORDER BY sensor_type;"

# Distribuição de status
docker exec -it postgres psql -U iotuser -d iotdb \
  -c "SELECT status, COUNT(*) FROM sensor_readings_raw GROUP BY status;"
```

### Parar o sistema

```bash
# Parar sem apagar dados
docker-compose down

# Parar e apagar todos os dados (começa do zero)
docker-compose down -v
```

## 🧪 Testes

```bash
# Instalar dependências
pip install pytest faker kafka-python

# Testes do Producer
cd producer
pytest tests/ -v

# Testes do Consumer (requer PySpark instalado)
cd consumer
pytest tests/ -v
```

### Cobertura dos testes

**Producer:**
- `test_status_normal` — valor dentro do range retorna normal
- `test_status_warning` — valor no limite warning
- `test_status_critical` — valor acima do limite critical
- `test_generate_reading_tem_todos_os_campos` — todos os campos obrigatórios presentes
- `test_generate_reading_value_nao_negativo` — valor nunca negativo (100 iterações)
- `test_generate_batch_retorna_50_leituras` — batch com exatamente 50 sensores

**Consumer:**
- `test_filter_remove_status_normal` — apenas warning/critical nos alertas
- `test_aggregation_avg` — média calculada corretamente
- `test_aggregation_min_max` — min e max identificados corretamente
- `test_null_filter_remove_sensor_id_nulo` — leituras nulas descartadas

## 🔮 Melhorias e Considerações Finais

### Melhorias de Arquitetura
- **Schema Registry** — validar schemas Avro no Kafka, evitando mensagens mal formatadas
- **Dead Letter Queue** — tópico separado para mensagens que falharam no processamento
- **Exactly-once semantics** — idempotent producer + transactional consumer
- **Kubernetes** — substituir Docker Compose para deploy em produção

### Melhorias de Observabilidade
- **Grafana + Prometheus** — dashboard em tempo real do pipeline
- **Alertas automáticos** — notificação quando sensor entra em status critical
- **Distributed tracing** — rastrear uma mensagem do Producer até o banco

### Desafios Encontrados
- **Sincronização de inicialização** — resolvido com `healthcheck` + `depends_on: condition: service_healthy`
- **Kafka NodeExists** — dados antigos do Zookeeper após reinicialização forçada, resolvido com `docker-compose down -v`
- **Java 17 indisponível** — migrado para Java 21 no Dockerfile do Consumer

### Resultados Obtidos
Em testes locais o pipeline processou mais de **1,4 milhão de mensagens** com:
- `sensor_readings_raw`: ~1.4M registros
- `sensor_aggregations`: ~1000 agregações por janela
- `sensor_alerts`: ~150 alertas críticos

---

Desenvolvido como teste técnico para Engenheiro(a) de Dados.
