#!/usr/bin/env python3
"""Spark Structured Streaming: ticks -> velas de 1 minuto -> topico velas.

Se ejecuta con spark-submit (imagen docker/spark). Usa event-time + watermark:
una vela se emite en modo append cuando el watermark supera su cierre, es decir
~WATERMARK segundos despues del final del minuto.
"""

import logging
import os
import threading

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    first,
    from_json,
    last,
    struct,
    to_json,
    unix_timestamp,
    window,
)
from pyspark.sql.functions import (
    max as spark_max,
)
from pyspark.sql.functions import (
    min as spark_min,
)
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("candles")


def env(name, default):
    value = os.environ.get(name)
    return default if value is None or value == "" else value


TICK_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), False),
        StructField("bid", DoubleType(), False),
        StructField("ask", DoubleType(), False),
        StructField("timestamp", LongType(), False),
    ]
)


def main():
    bootstrap = env("KAFKA_BOOTSTRAP", "kafka:9092")
    checkpoint = env("CANDLE_CHECKPOINT", "/checkpoints/candles")
    starting_offsets = env("STARTING_OFFSETS", "latest")
    watermark = env("WATERMARK", "10 seconds")
    trigger = env("TRIGGER", "5 seconds")
    topic_in = env("TOPIC_TICKS", "ticks")
    topic_out = env("TOPIC_CANDLES", "velas")

    spark = (
        SparkSession.builder.appName("forex-ticks-to-candles")
        .config("spark.sql.shuffle.partitions", env("SHUFFLE_PARTITIONS", "3"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))
    logger.info(
        "iniciando candles kafka=%s in=%s out=%s offsets=%s watermark=%s trigger=%s",
        bootstrap,
        topic_in,
        topic_out,
        starting_offsets,
        watermark,
        trigger,
    )

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic_in)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", env("MAX_OFFSETS_PER_TRIGGER", "50000"))
        .load()
    )

    ticks = (
        raw.select(from_json(col("value").cast("string"), TICK_SCHEMA).alias("t"))
        .select("t.*")
        .where(col("symbol").rlike("^[A-Z]{6}$"))
        .where((col("bid") > 0) & (col("ask") > 0) & (col("ask") >= col("bid")))
        .withColumn("price", (col("bid") + col("ask")) / 2.0)
        .withColumn("event_time", (col("timestamp") / 1000).cast("timestamp"))
    )

    candles = (
        ticks.withWatermark("event_time", watermark)
        .groupBy(col("symbol"), window(col("event_time"), "1 minute"))
        .agg(
            first("price").alias("open"),
            spark_max("price").alias("high"),
            spark_min("price").alias("low"),
            last("price").alias("close"),
            count("*").alias("num_ticks"),
        )
        .select(
            col("symbol").alias("symbol"),
            (unix_timestamp(col("window.start")) * 1000).cast("long").alias("inicio"),
            col("open"),
            col("high"),
            col("low"),
            col("close"),
            col("num_ticks"),
        )
    )

    payload = to_json(
        struct("symbol", "inicio", "open", "high", "low", "close", "num_ticks")
    )
    output = candles.select(col("symbol").alias("key"), payload.alias("value"))

    query = (
        output.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", topic_out)
        .option("checkpointLocation", checkpoint)
        .option("kafka.enable.idempotence", "true")
        .option("kafka.acks", "all")
        .outputMode("append")
        .trigger(processingTime=trigger)
        .queryName("ticks_to_candles")
        .start()
    )

    def progress_logger():
        while not stop.wait(60):
            progress = query.lastProgress
            if not progress:
                continue
            logger.info(
                "batch=%s input_rows=%s state_rows=%s",
                progress.get("batchId"),
                progress.get("numInputRows"),
                progress.get("stateOperators", [{}])[0].get("numRowsUpdated"),
            )

    stop = threading.Event()
    threading.Thread(target=progress_logger, name="progress", daemon=True).start()
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
    finally:
        stop.set()


if __name__ == "__main__":
    main()
