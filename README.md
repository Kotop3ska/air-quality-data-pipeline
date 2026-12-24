# Air Quality Data Pipeline

Стенд для загрузки, обработки и анализа данных о качестве воздуха с использованием Apache Kafka, Apache Airflow и ClickHouse.

👉🏻 [Подробное описание проекта](https://github.com/Kotop3ska/air-quality-data-pipeline/blob/main/DESCRIPTION.md)

## Запуск стенда
### 1. Скачайте zip-архив и распакуйте его в корневую папку виртуальной машины
👉🏻 https://github.com/Kotop3ska/air-quality-data-pipeline/releases/tag/1.0.0

### 2. Настройка окружения

В файле `.env` замените IP-адрес виртуальной машины на свой. Проверить его можно командой:

```
ip a
```

### Запуск контейнеров

Перейдите в папку проекта:

```
cd air-quality-data-pipeline/
```

Из корня проекта:

```bash
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d
```

Проверить состояние контейнеров:

```bash
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml ps
```

### 4. Инициализация ClickHouse

Из корня проекта выполните команду, которая запустит скрипт инициализации баз данных и создания таблиц:

```
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml \
  exec -T clickhouse-single-node \
  clickhouse-client --multiquery < sql/init_clickhouse.sql
```

### 5. Создание топика в Kafka:

```
docker exec kafka-kraft-single \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic air_quality_stream \
  --partitions 3 \
  --replication-factor 1
```

### 6. Настройка Airflow

Перейдите по адресу:
http://192.168.56.3:8080

*login: airflow*

*password: airflow*

#### Создайте два подключения во вкладке Admin -> Connections:

Подключение к ClickHouse (id: click_test, login: admin, password: admin, укажите ваш Host).

Подключение к Apache Kafka (kafka_default, тип Apache Kafka). В поле Config Dict укажите JSON с параметрами брокера и группы потребителей для Airflow:
```JSON
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest"
}
```

Включите оба DAG'а

### 7. Отправка данных в Kafka

Запустите генератор из корня проекта:

```bash
python3 producer/stream_generator.py
```

Генератор читает датасет `metraq_aq-2024.csv` и отправляет сообщения в топик `air_quality_stream`.


## Остановка стенда

```bash
docker compose --env-file .env \
  -f docker-compose-clickhouse-airflow-kafka-final.yaml down
```

