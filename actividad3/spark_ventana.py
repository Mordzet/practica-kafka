import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as spark_round, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "alertas-criticas"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def build_spark_session() -> SparkSession:
    builder = SparkSession.builder.appName("KafkaAlertasTemperaturaVentana").master(
        os.getenv("SPARK_MASTER", "local[*]")
    )
    if "--packages" not in os.getenv("PYSPARK_SUBMIT_ARGS", ""):
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    builder = builder.config("spark.sql.shuffle.partitions", "4")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    spark = build_spark_session()

    esquema_alerta = StructType(
        [
            StructField("sensor_id", StringType(), True),
            StructField("temperatura", DoubleType(), True),
            StructField("timestamp", StringType(), True),
        ]
    )

    flujo_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "earliest")
        .load()
    )

    alertas_df = (
        flujo_kafka.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), esquema_alerta).alias("data"))
        .select(
            col("data.sensor_id").alias("sensor_id"),
            col("data.temperatura").alias("temperatura"),
            to_timestamp(col("data.timestamp")).alias("timestamp"),
        )
        .filter(col("sensor_id").isNotNull() & col("timestamp").isNotNull())
    )

    media_por_ventana = (
        alertas_df.withWatermark("timestamp", "30 seconds")
        .groupBy(
            window(col("timestamp"), "30 seconds", "10 seconds"),
            col("sensor_id"),
        )
        .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))
        .select("window", "sensor_id", "temp_media")
    )

    consulta = (
        media_por_ventana.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print(
        f"⚡ Spark Structured Streaming (Ventana deslizante 30s / slide 10s) "
        f"escuchando '{TOPIC_NAME}'..."
    )
    consulta.awaitTermination()


if __name__ == "__main__":
    main()
