# Práctica Apache Kafka — Streaming, MongoDB y PySpark

Repositorio con la resolución práctica del módulo de **Apache Kafka** (modo KRaft), integrando procesamiento de eventos en tiempo real con **Python**, **MongoDB** y **Apache Spark Structured Streaming**.

---

## Estructura del Repositorio

- **`docker-compose.yml`**: Despliega el clúster local con:
  - `kafka-broker-1`: Broker Apache Kafka en modo **KRaft** (`localhost:9092`).
  - `kafka-init`: Inicializador automático de los topics (`test1`, `votos-eurovision` con 3 particiones, `telemetria-iot`, `telemetria-bruta` y `alertas-criticas`).
  - `mongodb`: Base de datos MongoDB (`localhost:27017`).
  - `mongo-express`: Interfaz web para inspeccionar colecciones MongoDB (`http://localhost:8081`).

### Práctica Guiada (`practica_guiada/`)
- **`productor_votos.py`**: Simula el envío de votos en tiempo real al topic `votos-eurovision` utilizando `id_usuario` como *Key* para garantizar el orden por partición.
- **`consumidor_votos.py`**: Consumidor perteneciente al Consumer Group `grupo-escrutinio` para demostrar reparto de particiones y rebalanceo automático ante caídas.

### Actividad 1 — Enriquecimiento de Datos en Vuelo (`actividad1/`)
- **`productor_iot.py`**: Emite lecturas de sensores (`S-01` a `S-04`) con temperatura aleatoria (`15`–`38 ºC`) cada 2 segundos al topic `telemetria-iot`.
- **`consumidor_iot.py`**: Consume de `telemetria-iot`, enriquece cada lectura con metadatos (`ubicacion`, `responsable`) y `timestamp` ISO, y almacena el documento resultante en MongoDB (`kafka_iot.telemetria_enriquecida`).

### Actividad 2 — Pipeline de Dos Topics (`actividad2/`)
- **`productor_sensor.py`**: Publica cada segundo en `telemetria-bruta` eventos JSON con `sensor_id`, `temperatura` y `timestamp`.
- **`filtro_alertas.py`**: Actúa simultáneamente como consumidor y productor; lee de `telemetria-bruta`, filtra lecturas críticas (`temperatura > 30 ºC`) y las republica en `alertas-criticas`.
- **`consumidor_mongodb.py`**: Consume únicamente del topic `alertas-criticas` y persiste las alertas en MongoDB (`kafka_iot.alertas_temperatura`).

### Actividad 3 — Análisis con Spark Structured Streaming (`actividad3/`)
- **`spark_conteo.py`**: Se suscribe con Spark Structured Streaming a `alertas-criticas` y muestra en consola cada 5 segundos el conteo acumulado de alertas por `sensor_id` (`outputMode("complete")`).
- **`spark_ventana.py`**: Calcula en tiempo real la temperatura media (`temp_media`) por `sensor_id` sobre una ventana deslizante de 30 segundos con avance de 10 segundos y `watermark` de 30 segundos (`outputMode("update")`).

---

### Panel Streamlit (`app_streamlit.py`)
Panel web para ejecutar y ver la práctica guiada y las 3 actividades desde el navegador: estado de Kafka/MongoDB, envío y lectura de votos por partición, enriquecimiento IoT, pipeline de alertas y análisis agregado.

```bash
streamlit run app_streamlit.py   # http://localhost:8501
```

---

## Puesta en Marcha Rápida

### 1. Levantar infraestructura Docker
```bash
docker compose up -d
```

### 2. Instalar dependencias de Python
```bash
pip install -r requirements.txt
```

### 3. Ejecutar Actividades

**Actividad 1:**
```bash
# Terminal 1
python actividad1/consumidor_iot.py
# Terminal 2
python actividad1/productor_iot.py
```

**Actividad 2:**
```bash
# Terminal 1
python actividad2/consumidor_mongodb.py
# Terminal 2
python actividad2/filtro_alertas.py
# Terminal 3
python actividad2/productor_sensor.py
```

**Actividad 3 (con el productor y filtro de la Actividad 2 en ejecución):**
```bash
# Terminal 4 - Conteo por sensor
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 actividad3/spark_conteo.py

# Terminal 5 - Media por ventana deslizante
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 actividad3/spark_ventana.py
```
