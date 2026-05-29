import json
import os
import time
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "heart-records")
DATASET_PATH = os.getenv("DATASET_PATH", "/app/data/heart.csv")
FALLBACK_DATASET_PATH = os.getenv("FALLBACK_DATASET_PATH", "/app/data/heart_sample.csv")
INTERVAL = float(os.getenv("SEND_INTERVAL_SECONDS", "1"))

def wait_for_kafka():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda v: str(v).encode("utf-8"),
            )
            print("Productor conectado a Kafka")
            return producer
        except NoBrokersAvailable:
            print("Kafka aún no está listo. Reintentando...")
            time.sleep(5)

def load_dataset():
    path = DATASET_PATH if os.path.exists(DATASET_PATH) else FALLBACK_DATASET_PATH
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"No se encontró {DATASET_PATH} ni {FALLBACK_DATASET_PATH}. "
            "Descarga heart.csv desde Kaggle y colócalo en la carpeta data/."
        )
    print(f"Leyendo dataset: {path}")
    return pd.read_csv(path)

def clean_record(record):
    output = {}
    for key, value in record.items():
        if pd.isna(value):
            output[key] = None
        elif hasattr(value, "item"):
            output[key] = value.item()
        else:
            output[key] = value
    output["event_time"] = datetime.now(timezone.utc).isoformat()
    return output

def main():
    producer = wait_for_kafka()
    df = load_dataset()

    patient_id = 1
    while True:
        for _, row in df.iterrows():
            record = clean_record(row.to_dict())
            record["patient_id"] = patient_id
            producer.send(TOPIC, key=patient_id, value=record)
            producer.flush()
            print(f"Enviado paciente {patient_id} al topic {TOPIC}: {record}")
            patient_id += 1
            time.sleep(INTERVAL)

if __name__ == "__main__":
    main()
