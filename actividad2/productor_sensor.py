import json
import os
import random
import time
from datetime import datetime
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC_NAME = "telemetria-bruta"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"📡 Productor de sensores iniciado. Publicando en '{TOPIC_NAME}' cada 1 segundo...")

    try:
        while True:
            mensaje = {
                "sensor_id": random.choice(SENSORES),
                "temperatura": round(random.uniform(15.0, 38.0), 2),
                "timestamp": datetime.now().isoformat(timespec="seconds"),
            }
            producer.send(TOPIC_NAME, value=mensaje)
            producer.flush()
            print(f"[TELEMETRÍA BRUTA] {mensaje}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n🛑 Productor de sensores detenido.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
