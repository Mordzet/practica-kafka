"""
Panel Streamlit para la práctica de Apache Kafka.

Ejecutar:
    docker compose up -d        # opcional: sin Docker se usa el modo simulación
    streamlit run app_streamlit.py
"""
import json
import random
import time
import warnings
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta

import pandas as pd
import streamlit as st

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

warnings.filterwarnings("ignore", category=DeprecationWarning)

st.set_page_config(page_title="Práctica Kafka", page_icon="📡", layout="wide")


@dataclass
class Mensaje:
    topic: str
    partition: int
    offset: int
    key: str | None
    value: dict


# ======================================================================
# Backend REAL (Kafka + MongoDB en Docker)
# ======================================================================
class BackendReal:
    nombre = "Kafka + MongoDB reales"

    def __init__(self):
        from kafka import KafkaProducer
        self._producer = KafkaProducer(
            bootstrap_servers=KAFKA,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )

    def crear_topics(self):
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError
        admin = KafkaAdminClient(bootstrap_servers=KAFKA)
        existentes = set(admin.list_topics())
        nuevos = [NewTopic(t, p, 1) for t, p in TOPICS.items() if t not in existentes]
        if nuevos:
            try:
                admin.create_topics(nuevos)
            except TopicAlreadyExistsError:
                pass
        admin.close()

    def enviar(self, topic, value, key=None):
        self._producer.send(topic, key=key, value=value)

    def flush(self):
        self._producer.flush()

    def consumir(self, topic, group_id=None):
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=KAFKA,
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
        )
        salida = []
        # 1) Esperar a que el grupo reciba sus particiones (puede tardar unos segundos)
        limite = time.time() + 15
        while not consumer.assignment() and time.time() < limite:
            for recs in consumer.poll(timeout_ms=500).values():
                salida.extend(recs)
        # 2) Leer hasta que no queden mensajes pendientes
        vacios = 0
        while vacios < 2:
            lote = consumer.poll(timeout_ms=1000)
            if not lote:
                vacios += 1
                continue
            vacios = 0
            for recs in lote.values():
                salida.extend(recs)
        if group_id is not None and salida:
            consumer.commit()   # guardar el offset del consumer group
        consumer.close()
        return [Mensaje(m.topic, m.partition, m.offset, m.key, m.value) for m in salida]

    def guardar(self, coleccion, docs):
        from pymongo import MongoClient
        if docs:
            MongoClient(MONGO_URI)[MONGO_DB][coleccion].insert_many([dict(d) for d in docs])

    def leer(self, coleccion):
        from pymongo import MongoClient
        return list(MongoClient(MONGO_URI)[MONGO_DB][coleccion].find({}, {"_id": 0}))

    def vaciar(self, coleccion):
        from pymongo import MongoClient
        MongoClient(MONGO_URI)[MONGO_DB][coleccion].delete_many({})


# ======================================================================
# Backend SIMULADO (broker y base de datos en memoria)
# ======================================================================
class BackendSimulado:
    """Imita el comportamiento de Kafka: topics con particiones, log append-only,
    offsets, enrutamiento por hash de la key y offsets por consumer group."""

    nombre = "Simulación en memoria"

    def __init__(self):
        self.log = {}           # topic -> [ [Mensaje,...] por partición ]
        self.rr = {}            # contador round-robin por topic
        self.offsets = {}       # (group, topic, partition) -> siguiente offset
        self.mongo = {}         # colección -> lista de documentos
        self.crear_topics()

    def crear_topics(self):
        for t, p in TOPICS.items():
            self.log.setdefault(t, [[] for _ in range(p)])
            self.rr.setdefault(t, 0)

    def _particion(self, topic, key):
        n = len(self.log[topic])
        if key is None:                       # sin key -> round-robin
            self.rr[topic] = (self.rr[topic] + 1) % n
            return self.rr[topic]
        return zlib.crc32(key.encode()) % n   # con key -> hash(key) % particiones

    def enviar(self, topic, value, key=None):
        p = self._particion(topic, key)
        part = self.log[topic][p]
        part.append(Mensaje(topic, p, len(part), key, dict(value)))

    def flush(self):
        pass

    def consumir(self, topic, group_id=None):
        salida = []
        for p, part in enumerate(self.log[topic]):
            desde = 0 if group_id is None else self.offsets.get((group_id, topic, p), 0)
            salida.extend(part[desde:])
            if group_id is not None:
                self.offsets[(group_id, topic, p)] = len(part)   # commit del offset
        return salida

    def guardar(self, coleccion, docs):
        self.mongo.setdefault(coleccion, []).extend(dict(d) for d in docs)

    def leer(self, coleccion):
        return list(self.mongo.get(coleccion, []))

    def vaciar(self, coleccion):
        self.mongo[coleccion] = []


# ======================================================================
# Selección de backend
# ======================================================================
def kafka_ok() -> bool:
    try:
        from kafka.admin import KafkaAdminClient
        admin = KafkaAdminClient(bootstrap_servers=KAFKA, request_timeout_ms=3000)
        admin.list_topics()
        admin.close()
        return True
    except Exception:
        return False


def mongo_ok() -> bool:
    try:
        from pymongo import MongoClient
        c = MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)
        c.admin.command("ping")
        c.close()
        return True
    except Exception:
        return False


@st.cache_data(ttl=15, show_spinner=False)
def estado_servicios():
    return kafka_ok(), mongo_ok()


k_ok, m_ok = estado_servicios()
reales = k_ok and m_ok

st.title("📡 Práctica Apache Kafka")
st.caption("Kafka (KRaft) · MongoDB · procesamiento en streaming")

c1, c2, c3 = st.columns([1, 1, 2])
c1.metric("Kafka (localhost:9092)", "🟢 Conectado" if k_ok else "🔴 Sin conexión")
c2.metric("MongoDB (localhost:27017)", "🟢 Conectado" if m_ok else "🔴 Sin conexión")
with c3:
    usar_sim = st.toggle("Modo simulación (sin Docker)", value=not reales, disabled=not reales,
                         help="Se activa automáticamente si Kafka o MongoDB no están disponibles.")
    if st.button("🔄 Volver a comprobar conexión"):
        estado_servicios.clear()
        st.rerun()

if usar_sim:
    if "sim" not in st.session_state:
        st.session_state.sim = BackendSimulado()
    be = st.session_state.sim
    st.warning(
        "**Modo simulación:** Kafka y MongoDB se imitan en memoria (particiones, offsets, keys y "
        "consumer groups). Para usar los servicios reales ejecuta `docker compose up -d` y pulsa "
        "*Volver a comprobar conexión*."
    )
else:
    if "real" not in st.session_state:
        st.session_state.real = BackendReal()
    be = st.session_state.real
    st.success("Conectado a **Kafka y MongoDB reales**.")

if st.button("Crear / verificar topics"):
    be.crear_topics()
    st.toast("Topics listos: " + ", ".join(TOPICS))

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
    n_cons = st.slider("Consumidores en `grupo-escrutinio`", 1, 4, 3, key="n_cons")

    if st.button("📱 Enviar votos", key="enviar_votos"):
        candidatos = ["Alice", "Bob", "Charlie", "Diana"]
        base = len(be.consumir("votos-eurovision"))
        for i in range(1, n_votos + 1):
            be.enviar(
                "votos-eurovision",
                {"id_voto": base + i, "candidato": random.choice(candidatos), "origen": "App iOS"},
                key=f"usuario-{random.randint(1, 5)}",
            )
        be.flush()
        st.success(f"{n_votos} votos enviados.")

    msgs = be.consumir("votos-eurovision")
    if not msgs:
        st.info("El topic está vacío. Pulsa *Enviar votos*.")
    else:
        df = pd.DataFrame(
            [{"particion": m.partition, "offset": m.offset, "key": m.key, **m.value} for m in msgs]
        )
        # Asignación de particiones a consumidores (estrategia range/round-robin)
        asignacion = {p: f"Consumidor {p % n_cons + 1}" for p in range(TOPICS["votos-eurovision"])}
        df["consumidor"] = df["particion"].map(asignacion)

        a, b, c = st.columns(3)
        a.markdown("**Votos por candidato**")
        a.bar_chart(df["candidato"].value_counts())
        b.markdown("**Mensajes por partición**")
        b.bar_chart(df["particion"].value_counts().sort_index())
        c.markdown("**Carga por consumidor**")
        c.bar_chart(df["consumidor"].value_counts().sort_index())

        ociosos = n_cons - min(n_cons, TOPICS["votos-eurovision"])
        st.markdown(
            "**Asignación de particiones:** "
            + " · ".join(f"P{p} → {c}" for p, c in asignacion.items())
            + (f"  —  ⚠️ {ociosos} consumidor(es) ocioso(s)" if ociosos else "")
        )
        st.markdown("**Usuario → partición** (cada key siempre en una única partición)")
        st.dataframe(
            df.groupby("key")["particion"].agg(lambda s: sorted(set(s))).rename("particiones"),
            width="stretch",
        )
        with st.expander("Ver mensajes"):
            st.dataframe(df.sort_values("id_voto"), width="stretch")

# ---------------------------------------------------------------- actividad 1
with tab_a1:
    st.subheader("Enriquecimiento de datos en vuelo → MongoDB")
    st.dataframe(pd.DataFrame(SENSORES_INFO).T.rename_axis("sensor_id"), width="stretch")
    n = st.slider("Lecturas a generar", 5, 100, 10, key="n_iot")
    c1, c2, c3 = st.columns(3)
    if c1.button("1️⃣ Producir telemetría (productor_iot)"):
        for _ in range(n):
            be.enviar("telemetria-iot", {"sensor_id": random.choice(list(SENSORES_INFO)),
                                         "temperatura": round(random.uniform(15, 38), 1)})
        be.flush()
        st.success(f"{n} lecturas enviadas a `telemetria-iot`.")
    if c2.button("2️⃣ Consumir y enriquecer (consumidor_iot)"):
        nuevos = be.consumir("telemetria-iot", group_id="grupo-enriquecimiento-iot")
        ahora = datetime.now()
        docs = []
        for i, m in enumerate(nuevos):
            meta = SENSORES_INFO.get(m.value["sensor_id"], {"ubicacion": "Desconocida", "responsable": "-"})
            ts = (ahora + timedelta(seconds=2 * i)).isoformat(timespec="seconds")
            docs.append({**m.value, **meta, "timestamp": ts})
        be.guardar("telemetria_enriquecida", docs)
        st.success(f"{len(docs)} documentos nuevos guardados en MongoDB.")
    if c3.button("🗑️ Vaciar colección", key="vaciar1"):
        be.vaciar("telemetria_enriquecida")

    docs = be.leer("telemetria_enriquecida")
    st.markdown(f"**Colección `telemetria_enriquecida`** — {len(docs)} documentos")
    if docs:
        st.dataframe(pd.DataFrame(docs).sort_values("timestamp", ascending=False), width="stretch")
        with st.expander("Ejemplo de documento JSON"):
            st.json(docs[-1])

# ---------------------------------------------------------------- actividad 2
with tab_a2:
    st.subheader("Pipeline de dos topics")
    st.code(
        "productor_sensor → telemetria-bruta → filtro_alertas (temp > 30) "
        "→ alertas-criticas → consumidor_mongodb → MongoDB",
        language="text",
    )
    n = st.slider("Lecturas a generar", 10, 300, 60, key="n_bruta")
    c1, c2, c3, c4 = st.columns(4)
    if c1.button("1️⃣ productor_sensor"):
        inicio = datetime.now()
        for i in range(n):
            be.enviar("telemetria-bruta", {
                "sensor_id": random.choice(list(SENSORES_INFO)),
                "temperatura": round(random.uniform(15, 38), 2),
                "timestamp": (inicio + timedelta(seconds=i)).isoformat(timespec="seconds"),
            })
        be.flush()
        st.success(f"{n} lecturas en `telemetria-bruta` (1 por segundo).")
    if c2.button("2️⃣ filtro_alertas"):
        leidos = be.consumir("telemetria-bruta", group_id="grupo-filtro-alertas")
        criticas = [m.value for m in leidos if float(m.value["temperatura"]) > 30]
        for ev in criticas:
            be.enviar("alertas-criticas", ev)
        be.flush()
        st.success(f"Leídos {len(leidos)} · reenviados {len(criticas)} · descartados {len(leidos) - len(criticas)}")
    if c3.button("3️⃣ consumidor_mongodb"):
        nuevos = be.consumir("alertas-criticas", group_id="grupo-persistencia-alertas")
        be.guardar("alertas_temperatura", [m.value for m in nuevos])
        st.success(f"{len(nuevos)} alertas guardadas en MongoDB.")
    if c4.button("🗑️ Vaciar colección", key="vaciar2"):
        be.vaciar("alertas_temperatura")

    alertas = be.leer("alertas_temperatura")
    st.markdown(f"**Colección `alertas_temperatura`** — {len(alertas)} documentos")
    if alertas:
        df = pd.DataFrame(alertas)
        st.metric("Temperatura mínima almacenada", f"{df['temperatura'].min():.2f} ºC",
                  help="Debe ser siempre > 30 ºC")
        st.dataframe(df.sort_values("timestamp", ascending=False), width="stretch")

# ---------------------------------------------------------------- actividad 3
with tab_a3:
    st.subheader("Análisis agregado sobre `alertas-criticas`")
    st.info(
        "Vista equivalente a los scripts PySpark (`actividad3/spark_conteo.py` y "
        "`actividad3/spark_ventana.py`), calculada con pandas sobre el topic."
    )
    msgs = be.consumir("alertas-criticas")
    if not msgs:
        st.info("No hay alertas todavía. Ejecuta los pasos 1️⃣ y 2️⃣ de la Actividad 2.")
    else:
        df = pd.DataFrame([m.value for m in msgs])
        df["timestamp"] = pd.to_datetime(df["timestamp"])

        st.markdown("**Script A — conteo de alertas por sensor** (`outputMode complete`)")
        conteo = df.groupby("sensor_id").size().rename("count").reset_index()
        a, b = st.columns(2)
        a.dataframe(conteo, width="stretch", hide_index=True)
        b.bar_chart(conteo.set_index("sensor_id"))

        st.markdown("**Script B — temperatura media, ventana 30 s / slide 10 s**")
        filas = []
        t = df["timestamp"].min().floor("10s") - pd.Timedelta(seconds=20)
        fin = df["timestamp"].max()
        while t <= fin:
            w = df[(df["timestamp"] >= t) & (df["timestamp"] < t + pd.Timedelta(seconds=30))]
            for sid, g in w.groupby("sensor_id"):
                filas.append({
                    "window": f"{{{t:%Y-%m-%d %H:%M:%S}, {t + pd.Timedelta(seconds=30):%Y-%m-%d %H:%M:%S}}}",
                    "inicio": t,
                    "sensor_id": sid,
                    "temp_media": round(g["temperatura"].mean(), 2),
                })
            t += pd.Timedelta(seconds=10)
        ventanas = pd.DataFrame(filas)
        st.dataframe(ventanas[["window", "sensor_id", "temp_media"]], width="stretch", hide_index=True)
        st.line_chart(ventanas.pivot_table(index="inicio", columns="sensor_id", values="temp_media"))

st.divider()
st.caption(f"Backend: {be.nombre} · Actualizado {datetime.now():%H:%M:%S}")
