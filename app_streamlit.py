"""
Panel Streamlit para la práctica de Apache Kafka.

Ejecutar:
    docker compose up -d
    streamlit run app_streamlit.py
"""
import json
import random
import time
from datetime import datetime

import pandas as pd
import streamlit as st
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pymongo import MongoClient

KAFKA = "localhost:9092"
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "kafka_iot"

SENSORES_INFO = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}
TOPICS = {
    "votos-eurovision": 3,
    "telemetria-iot": 1,
    "telemetria-bruta": 1,
    "alertas-criticas": 1,
}

st.set_page_config(page_title="Práctica Kafka", page_icon="📡", layout="wide")


# ---------------------------------------------------------------- utilidades
def kafka_ok() -> bool:
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA, request_timeout_ms=3000)
        admin.list_topics()
        admin.close()
        return True
    except Exception:
        return False


def mongo_ok() -> bool:
    try:
        c = MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)
        c.admin.command("ping")
        c.close()
        return True
    except Exception:
        return False


def crear_topics():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA)
    existentes = set(admin.list_topics())
    nuevos = [
        NewTopic(name=t, num_partitions=p, replication_factor=1)
        for t, p in TOPICS.items()
        if t not in existentes
    ]
    if nuevos:
        try:
            admin.create_topics(nuevos)
        except TopicAlreadyExistsError:
            pass
    admin.close()


def productor(con_clave=False) -> KafkaProducer:
    kwargs = dict(
        bootstrap_servers=KAFKA,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    if con_clave:
        kwargs["key_serializer"] = lambda k: k.encode("utf-8")
    return KafkaProducer(**kwargs)


def consumir(topic, group_id=None, timeout_ms=3000, max_msgs=10_000):
    """Lee los mensajes disponibles de un topic y termina al quedarse sin datos."""
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA,
        group_id=group_id,
        auto_offset_reset="earliest",
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
    )
    salida = []
    for msg in consumer:
        salida.append(msg)
        if len(salida) >= max_msgs:
            break
    consumer.close()
    return salida


def coleccion(nombre):
    return MongoClient(MONGO_URI)[MONGO_DB][nombre]


# ---------------------------------------------------------------- cabecera
st.title("📡 Práctica Apache Kafka")
st.caption("Kafka (KRaft) · MongoDB · procesamiento en streaming")

col1, col2, col3 = st.columns([1, 1, 2])
k_ok, m_ok = kafka_ok(), mongo_ok()
col1.metric("Kafka (localhost:9092)", "🟢 Conectado" if k_ok else "🔴 Sin conexión")
col2.metric("MongoDB (localhost:27017)", "🟢 Conectado" if m_ok else "🔴 Sin conexión")
with col3:
    if k_ok and st.button("Crear / verificar topics"):
        crear_topics()
        st.success("Topics listos: " + ", ".join(TOPICS))

if not k_ok:
    st.error("No hay conexión con Kafka. Levanta el entorno con `docker compose up -d` y recarga la página.")
    st.stop()

tab_guiada, tab_a1, tab_a2, tab_a3 = st.tabs(
    ["🗳️ Práctica guiada", "🌡️ Actividad 1", "🚨 Actividad 2", "⚡ Actividad 3"]
)

# ---------------------------------------------------------------- práctica guiada
with tab_guiada:
    st.subheader("Escalabilidad con Consumer Groups — votos Eurovisión")
    st.write(
        "Los votos se envían con `id_usuario` como **Key**: Kafka aplica "
        "`hash(key) % 3` y cada usuario cae siempre en la misma partición."
    )
    n_votos = st.slider("Número de votos a enviar", 10, 500, 50, key="n_votos")
    if st.button("📱 Enviar votos", key="enviar_votos"):
        prod = productor(con_clave=True)
        candidatos = ["Alice", "Bob", "Charlie", "Diana"]
        for i in range(1, n_votos + 1):
            prod.send(
                "votos-eurovision",
                key=f"usuario-{random.randint(1, 5)}",
                value={"id_voto": i, "candidato": random.choice(candidatos), "origen": "App iOS"},
            )
        prod.flush()
        prod.close()
        st.success(f"{n_votos} votos enviados.")

    if st.button("📊 Leer escrutinio", key="leer_votos"):
        msgs = consumir("votos-eurovision")
        if not msgs:
            st.info("El topic está vacío.")
        else:
            df = pd.DataFrame(
                [{"particion": m.partition, "offset": m.offset, "key": m.key, **m.value} for m in msgs]
            )
            c1, c2 = st.columns(2)
            c1.markdown("**Votos por candidato**")
            c1.bar_chart(df["candidato"].value_counts())
            c2.markdown("**Mensajes por partición**")
            c2.bar_chart(df["particion"].value_counts().sort_index())
            st.markdown("**Usuario → partición** (cada key siempre en una única partición)")
            st.dataframe(
                df.groupby("key")["particion"].agg(lambda s: sorted(set(s))).rename("particiones"),
                use_container_width=True,
            )
            st.dataframe(df.tail(50), use_container_width=True)

# ---------------------------------------------------------------- actividad 1
with tab_a1:
    st.subheader("Enriquecimiento de datos en vuelo → MongoDB")
    st.dataframe(pd.DataFrame(SENSORES_INFO).T.rename_axis("sensor_id"), use_container_width=True)
    if not m_ok:
        st.warning("MongoDB no está disponible.")
    else:
        n = st.slider("Lecturas a generar", 5, 100, 10, key="n_iot")
        c1, c2 = st.columns(2)
        if c1.button("1️⃣ Producir telemetría (productor_iot)"):
            prod = productor()
            for _ in range(n):
                prod.send(
                    "telemetria-iot",
                    {"sensor_id": random.choice(list(SENSORES_INFO)),
                     "temperatura": round(random.uniform(15, 38), 1)},
                )
            prod.flush()
            prod.close()
            st.success(f"{n} lecturas enviadas a `telemetria-iot`.")
        if c2.button("2️⃣ Consumir y enriquecer (consumidor_iot)"):
            msgs = consumir("telemetria-iot", group_id="grupo-enriquecimiento-iot")
            col = coleccion("telemetria_enriquecida")
            docs = []
            for m in msgs:
                meta = SENSORES_INFO.get(m.value["sensor_id"], {"ubicacion": "Desconocida", "responsable": "-"})
                docs.append({**m.value, **meta, "timestamp": datetime.now().isoformat(timespec="seconds")})
            if docs:
                col.insert_many([d.copy() for d in docs])
            st.success(f"{len(docs)} documentos nuevos guardados en MongoDB.")

        docs = list(coleccion("telemetria_enriquecida").find({}, {"_id": 0}).sort("timestamp", -1))
        st.markdown(f"**Colección `telemetria_enriquecida`** — {len(docs)} documentos")
        if docs:
            st.dataframe(pd.DataFrame(docs), use_container_width=True)

# ---------------------------------------------------------------- actividad 2
with tab_a2:
    st.subheader("Pipeline de dos topics")
    st.code(
        "productor_sensor → telemetria-bruta → filtro_alertas (temp > 30) "
        "→ alertas-criticas → consumidor_mongodb → MongoDB",
        language="text",
    )
    if not m_ok:
        st.warning("MongoDB no está disponible.")
    else:
        n = st.slider("Lecturas a generar", 10, 300, 30, key="n_bruta")
        c1, c2, c3 = st.columns(3)
        if c1.button("1️⃣ productor_sensor"):
            prod = productor()
            for _ in range(n):
                prod.send(
                    "telemetria-bruta",
                    {"sensor_id": random.choice(list(SENSORES_INFO)),
                     "temperatura": round(random.uniform(15, 38), 2),
                     "timestamp": datetime.now().isoformat(timespec="seconds")},
                )
                time.sleep(0.02)
            prod.flush()
            prod.close()
            st.success(f"{n} lecturas en `telemetria-bruta`.")
        if c2.button("2️⃣ filtro_alertas"):
            msgs = consumir("telemetria-bruta", group_id="grupo-filtro-alertas")
            prod = productor()
            criticas = [m.value for m in msgs if float(m.value["temperatura"]) > 30]
            for ev in criticas:
                prod.send("alertas-criticas", ev)
            prod.flush()
            prod.close()
            st.success(f"Leídos {len(msgs)} · reenviados {len(criticas)} · descartados {len(msgs) - len(criticas)}")
        if c3.button("3️⃣ consumidor_mongodb"):
            msgs = consumir("alertas-criticas", group_id="grupo-persistencia-alertas")
            if msgs:
                coleccion("alertas_temperatura").insert_many([dict(m.value) for m in msgs])
            st.success(f"{len(msgs)} alertas guardadas en MongoDB.")

        alertas = list(coleccion("alertas_temperatura").find({}, {"_id": 0}).sort("timestamp", -1))
        st.markdown(f"**Colección `alertas_temperatura`** — {len(alertas)} documentos")
        if alertas:
            df = pd.DataFrame(alertas)
            st.metric("Temperatura mínima almacenada", f"{df['temperatura'].min():.2f} ºC",
                      help="Debe ser siempre > 30 ºC")
            st.dataframe(df, use_container_width=True)

# ---------------------------------------------------------------- actividad 3
with tab_a3:
    st.subheader("Análisis agregado sobre `alertas-criticas`")
    st.info(
        "Vista equivalente a los scripts PySpark (`actividad3/spark_conteo.py` y "
        "`actividad3/spark_ventana.py`), calculada con pandas sobre el topic."
    )
    if st.button("🔄 Actualizar análisis"):
        msgs = consumir("alertas-criticas")
        if not msgs:
            st.info("No hay alertas todavía. Ejecuta la Actividad 2.")
        else:
            df = pd.DataFrame([m.value for m in msgs])
            df["timestamp"] = pd.to_datetime(df["timestamp"])

            st.markdown("**Script A — conteo de alertas por sensor** (`outputMode complete`)")
            conteo = df.groupby("sensor_id").size().rename("count").reset_index()
            c1, c2 = st.columns(2)
            c1.dataframe(conteo, use_container_width=True)
            c2.bar_chart(conteo.set_index("sensor_id"))

            st.markdown("**Script B — temperatura media, ventana 30 s / slide 10 s**")
            filas = []
            inicio = df["timestamp"].min().floor("10s") - pd.Timedelta(seconds=20)
            fin = df["timestamp"].max()
            t = inicio
            while t <= fin:
                w = df[(df["timestamp"] >= t) & (df["timestamp"] < t + pd.Timedelta(seconds=30))]
                for sid, g in w.groupby("sensor_id"):
                    filas.append({
                        "window": f"{{{t}, {t + pd.Timedelta(seconds=30)}}}",
                        "sensor_id": sid,
                        "temp_media": round(g["temperatura"].mean(), 2),
                    })
                t += pd.Timedelta(seconds=10)
            st.dataframe(pd.DataFrame(filas), use_container_width=True)

st.divider()
st.caption(f"Actualizado {datetime.now():%H:%M:%S}")
