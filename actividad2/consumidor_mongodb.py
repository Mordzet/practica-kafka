import json
import os
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC_NAME = "alertas-criticas"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "kafka_iot")
MONGO_COLLECTION = "alertas_temperatura"


def main():
    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client[MONGO_DB][MONGO_COLLECTION]

    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="grupo-persistencia-alertas",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(
        f"💾 Consumidor MongoDB iniciado. Leyendo '{TOPIC_NAME}' -> "
        f"MongoDB ({MONGO_DB}.{MONGO_COLLECTION})..."
    )

    try:
        for record in consumer:
            alerta = record.value
            coleccion.insert_one(alerta.copy())
            print(f"[ALERTA GUARDADA EN MONGODB] {json.dumps(alerta, ensure_ascii=False)}")
    except KeyboardInterrupt:
        print("\n🛑 Consumidor MongoDB detenido.")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
