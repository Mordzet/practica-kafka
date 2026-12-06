import json
import os
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC_NAME = "telemetria-iot"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "kafka_iot")
MONGO_COLLECTION = "telemetria_enriquecida"

SENSORES_INFO = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}


def main():
    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client[MONGO_DB][MONGO_COLLECTION]

    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="grupo-enriquecimiento-iot",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(
        f"📥 Consumidor IoT iniciado. Escuchando '{TOPIC_NAME}' y guardando en "
        f"MongoDB ({MONGO_DB}.{MONGO_COLLECTION})..."
    )

    try:
        for record in consumer:
            datos = record.value
            sensor_id = datos.get("sensor_id")
            meta = SENSORES_INFO.get(
                sensor_id,
                {"ubicacion": "Desconocida", "responsable": "Sin asignar"},
            )

            documento = {
                "sensor_id": sensor_id,
                "temperatura": datos.get("temperatura"),
                "ubicacion": meta["ubicacion"],
                "responsable": meta["responsable"],
                "timestamp": datetime.now().isoformat(timespec="seconds"),
            }

            coleccion.insert_one(documento.copy())
            print(f"[GUARDADO EN MONGODB] {json.dumps(documento, ensure_ascii=False)}")
    except KeyboardInterrupt:
        print("\n🛑 Consumidor IoT detenido por el usuario.")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
