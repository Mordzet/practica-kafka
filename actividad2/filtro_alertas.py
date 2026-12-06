import json
import os
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
INPUT_TOPIC = "telemetria-bruta"
OUTPUT_TOPIC = "alertas-criticas"
UMBRAL_TEMPERATURA = 30.0


def main():
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="grupo-filtro-alertas",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(
        f"🔍 Filtro de alertas activo: '{INPUT_TOPIC}' -> '{OUTPUT_TOPIC}' "
        f"(solo temperatura > {UMBRAL_TEMPERATURA}ºC)..."
    )

    try:
        for record in consumer:
            evento = record.value
            temperatura = float(evento.get("temperatura", 0.0))

            if temperatura > UMBRAL_TEMPERATURA:
                producer.send(OUTPUT_TOPIC, value=evento)
                producer.flush()
                print(f"🚨 [ALERTA CRÍTICA -> {OUTPUT_TOPIC}] {evento}")
            else:
                print(f"   [Descartado <= {UMBRAL_TEMPERATURA}ºC] {evento}")
    except KeyboardInterrupt:
        print("\n🛑 Filtro de alertas detenido.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
