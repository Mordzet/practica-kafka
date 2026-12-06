import json
import os
import random
import time
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC_NAME = "telemetria-iot"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"🌡️ Productor IoT iniciado. Enviando telemetría al topic '{TOPIC_NAME}' cada 2 segundos...")

    try:
        while True:
            mensaje = {
                "sensor_id": random.choice(SENSORES),
                "temperatura": round(random.uniform(15.0, 38.0), 1),
            }
            producer.send(TOPIC_NAME, value=mensaje)
            producer.flush()
            print(f"[ENVIADO] {mensaje}")
            time.sleep(2)
    except KeyboardInterrupt:
        print("\n🛑 Productor IoT detenido por el usuario.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
