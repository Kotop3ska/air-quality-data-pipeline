#!/usr/bin/env python3

import csv
import gzip
import json
import subprocess
import time
import sys

# Configuration
CSV_PATH = "producer/metraq_aq-2024.csv.gz"
TOPIC = "air_quality_stream"
CONTAINER = "kafka-kraft-single"

BATCH_SIZE = 10000
BATCH_DELAY = 1

BUSINESS_ERROR_INTERVAL = 10
BROKEN_JSON_INTERVAL = 25

cmd = [
    "docker", "exec", "-i", CONTAINER,
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", TOPIC,
    "--producer-property",
    "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
    "--producer-property", "linger.ms=20",
    "--producer-property", "batch.size=65536"
]

columns = [
    "sensor_id",
    "sensor_name",
    "utm_x",
    "utm_y",
    "magnitude_id",
    "magnitude_name",
    "entry_date",
    "value",
    "is_interpolated"
]

# Global counters
i = 1
batch_number = 0

valid_count = 0
temperature_error_count = 0
humidity_error_count = 0
broken_json_count = 0

next_error_type = "TEMP"
next_business_at = BUSINESS_ERROR_INTERVAL

batch = []

try:
    # Read the compressed CSV without extracting it to disk
    with gzip.open(
        CSV_PATH,
        "rt",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            text=True,
            encoding="utf-8"
        )

        print("Генератор запущен.")
        print(f"Источник: {CSV_PATH}")
        print(f"Размер пачки: {BATCH_SIZE}")
        print(f"Пауза: {BATCH_DELAY} сек.")
        print("Для остановки нажмите Ctrl+C.\n")

        try:
            for row in reader:
                msg = {
                    column: row[column]
                    for column in columns
                }

                # Inject malformed JSON
                if i % BROKEN_JSON_INTERVAL == 0:
                    line = '{"broken_json_payload": 12345'
                    tag = "BROKEN_JSON"

                    broken_json_count += 1

                # Inject business errors
                elif (
                    i >= next_business_at
                    and msg["magnitude_name"] == next_error_type
                ):
                    if next_error_type == "TEMP":
                        msg["value"] = "100"
                        tag = "TEMPERATURE_ERROR"

                        temperature_error_count += 1
                        next_error_type = "HR"

                    else:
                        msg["value"] = "120"
                        tag = "HUMIDITY_ERROR"

                        humidity_error_count += 1
                        next_error_type = "TEMP"

                    next_business_at = i + BUSINESS_ERROR_INTERVAL

                    line = json.dumps(
                        msg,
                        ensure_ascii=False
                    )

                # Send valid dataset records
                else:
                    line = json.dumps(
                        msg,
                        ensure_ascii=False
                    )

                    tag = "VALID"
                    valid_count += 1

                batch.append(line)

                i += 1

                # Send a batch
                if len(batch) >= BATCH_SIZE:
                    batch_number += 1

                    proc.stdin.write(
                        "\n".join(batch) + "\n"
                    )
                    proc.stdin.flush()

                    print(f"Пачка: {batch_number}")
                    print(f"VALID: {valid_count}")
                    print(f"TEMP errors: {temperature_error_count}")
                    print(f"HR errors: {humidity_error_count}")
                    print(f"BROKEN_JSON: {broken_json_count}")

                    batch.clear()

                    time.sleep(BATCH_DELAY)

            # Send remaining messages
            if batch:
                proc.stdin.write(
                    "\n".join(batch) + "\n"
                )
                proc.stdin.flush()
                batch.clear()

        finally:
            proc.stdin.close()
            proc.wait()

except KeyboardInterrupt:
    print("\nОстановка генератора...")

except FileNotFoundError:
    print(f"Ошибка: файл {CSV_PATH} не найден.")
    sys.exit(1)

print(f"Обработано строк: {i - 1}")
print(f"VALID: {valid_count}")
print(f"TEMP errors: {temperature_error_count}")
print(f"HR errors: {humidity_error_count}")
print(f"BROKEN_JSON: {broken_json_count}")
