"""
PySpark consumer.
Reads client tickets from the client_tickets topic,
transforms and writes enriched tickets to PostgreSQL.
Aggregations use Spark state store (complete mode) for
cumulative counts maintained in memory across batches.
A retry/buffer/replay mechanism handles PostgreSQL downtime.
"""

import logging
import os
import shutil
import time
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as sF
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
)
from py4j.protocol import Py4JJavaError

# Load environment variables
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

# Configuration
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.getenv("TOPIC", "client_tickets")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "tickets")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")
POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
POSTGRES_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}

LOG_DIR = os.getenv("LOG_DIR", "./logs")
BUFFER_DIR = os.getenv("BUFFER_DIR", "./buffer")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "./checkpoints")

MAX_RETRIES = 3
RETRY_DELAY = 5.0

# Logger
Path(LOG_DIR).mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(f"{LOG_DIR}/consumer.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger(__name__)

# Support team assignment based on request type
SUPPORT_TEAMS = {
    "Technical incident": "Infrastructure Team",
    "Information request": "Customer Service",
    "Complaint": "Quality Assurance",
    "Refund request": "Billing Team",
    "Installation support": "Technical Support",
    "Account update": "Account Management",
}


def create_spark_session() -> SparkSession:
    """
    Create and configure the Spark session.
    In local mode, JARs are downloaded via spark.jars.packages.
    In Docker, JARs are provided by spark-submit in the Dockerfile.

    :return: SparkSession instance
    :rtype: SparkSession
    """

    logger.info("Creating Spark session...")

    builder = (
        SparkSession.builder
        .appName("Ticket Processing")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
    )

    if os.getenv("SPARK_ENV", "local") == "local":
        builder = (
            builder
            .master("local[4]")
            .config(
                "spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.postgresql:postgresql:42.6.0"
            )
        )
    else:
        builder = (
            builder
            .master("local[*]")
            .config("spark.jars", ",".join(
                [f"/app/jars/{f}" for f in os.listdir("/app/jars")]
            ))
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark session created.")

    return spark


def get_ticket_schema() -> StructType:
    """
    Define the schema for ticket JSON messages.
    
    :return: Ticket schema
    :rtype: StructType
    """

    return StructType([
        StructField("ticket_id", IntegerType(), False),
        StructField("client_id", IntegerType(), False),
        StructField("created_at", StringType(), False),
        StructField("request", StringType(), False),
        StructField("request_type", StringType(), False),
        StructField("priority", StringType(), False),
    ])


def read_from_redpanda(spark: SparkSession) -> DataFrame:
    """
    Read streaming data from the topic.
    
    :param spark: Spark session
    :type spark: SparkSession
    :return: Raw stream
    :rtype: DataFrame
    """

    logger.info("Connecting to topic '%s'...", TOPIC)

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    logger.info("Connected to topic.")
    return raw_stream


def transform_tickets(raw_stream: DataFrame, schema: StructType) -> DataFrame:
    """
    Parse JSON, assign support team, add processing metadata.
    
    :param raw_stream: Raw stream
    :type raw_stream: DataFrame
    :param schema: Ticket schema
    :type schema: StructType
    :return: Enriched ticket
    :rtype: DataFrame
    """

    # Parse the JSON value from message
    parsed = (
        raw_stream
        .selectExpr("CAST(value AS STRING) as json_value")
        .select(sF.from_json(sF.col("json_value"), schema).alias("ticket"))
        .select("ticket.*")
    )

    support_team_col = sF.lit(None).cast(StringType())
    for request_type, team in SUPPORT_TEAMS.items():
        support_team_col = sF.when(
            sF.col("request_type") == request_type, sF.lit(team)
        ).otherwise(support_team_col)

    # Add transformations
    enriched = (
        parsed
        .withColumn("created_at", sF.to_timestamp("created_at"))
        .withColumn("support_team", support_team_col)
        .withColumn("processed_at", sF.current_timestamp())
        .withColumn(
            "priority_level",
            sF.when(sF.col("priority") == "critical", 4)
            .when(sF.col("priority") == "high", 3)
            .when(sF.col("priority") == "medium", 2)
            .otherwise(1)
        )
    )

    return enriched


def write_to_postgres(df: DataFrame, table: str, mode: str = "append"):
    """
    Write a DataFrame to PostgreSQL with retry.
    Save to local buffer when all attempts failed.

    :param df: Data to write to PostgreSQL
    :type df: DataFrame
    :param table: Target table
    :type table: str
    :param mode: Write mode (default: "append")
    :type mode: str
    """

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            df.write.jdbc(
                url=POSTGRES_URL,
                table=table,
                mode=mode,
                properties=POSTGRES_PROPERTIES,
            )
            return True
        except Py4JJavaError as e:
            short_msg = str(e).split("\n", maxsplit=1)[0]
            logger.warning(
                "PostgreSQL write to '%s' failed (attempt %d/%d): %s",
                table, attempt, MAX_RETRIES, short_msg
            )
            time.sleep(RETRY_DELAY)

    # All retries failed: save locally as Parquet buffer
    buffer_path = os.path.join(
        BUFFER_DIR, table, datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    logger.error(
        "PostgreSQL unreachable. Saving to buffer: %s", buffer_path
    )
    df.write.mode("append").parquet(buffer_path)
    return False


def replay_buffer(spark: SparkSession):
    """
    Replay buffered Parquet files to PostgreSQL if available.
    
    :param spark: Spark session
    :type spark: SparkSession
    """

    if not os.path.exists(BUFFER_DIR):
        return

    for table in os.listdir(BUFFER_DIR):
        table_dir = os.path.join(BUFFER_DIR, table)

        if not os.path.isdir(table_dir):
            continue

        for batch_dir in os.listdir(table_dir):
            batch_path = os.path.join(table_dir, batch_dir)

            try:
                df = spark.read.parquet(batch_path)
                df.write.jdbc(
                    url=POSTGRES_URL,
                    table=table,
                    mode="append",
                    properties=POSTGRES_PROPERTIES,
                )
                shutil.rmtree(batch_path)
                logger.info("Buffer replayed: %s -> %s", batch_path, table)

            except Py4JJavaError as e:
                short_msg = str(e).split("\n", maxsplit=1)[0]
                logger.warning(
                    "Buffer replay failed for %s: %s", batch_path, short_msg
                )
                return


def write_enriched_tickets(df: DataFrame, batch_id: int):
    """
    Write enriched tickets to PostgreSQL.
    If write fails, next batch rewrites everything (state store).

    :param df: Enriched tickets dataframe
    :type df: DataFrame
    :param batch_id: Batch ID
    :type batch_id: int
    """

    df = df.persist()
    count = df.count()

    if count == 0:
        df.unpersist()
        return

    logger.info("Batch %d: processing %d tickets...", batch_id, count)

    # Replay buffer
    replay_buffer(df.sparkSession)

    # Log sample of enriched tickets
    logger.info("Batch %d: enriched tickets sample:", batch_id)
    for row in df.limit(5).collect():
        logger.info(
            "  Ticket #%04d | Client %3d | %-22s | %-10s | Team: %s",
            row["ticket_id"],
            row["client_id"],
            row["request_type"],
            row["priority"],
            row["support_team"],
        )

    write_to_postgres(df, "tickets", "append")

    logger.info("Batch %d: done.", batch_id)

    df.unpersist()


def write_by_type(df: DataFrame, batch_id: int):
    """
    Write aggregations by type to PostgreSQL.
    If write fails, next batch rewrites everything (state store).

    :param df: Aggregation by type dataframe
    :type df: DataFrame
    :param batch_id: Batch ID
    :type batch_id: int
    """

    count = df.count()
    if count == 0:
        return

    logger.info("Aggregation by type (batch %d):", batch_id)
    for row in df.collect():
        logger.info(
            "  %-22s | Team: %-22s | Count: %d | Avg priority: %.2f",
            row["request_type"],
            row["support_team"],
            row["ticket_count"],
            row["avg_priority"],
        )

    write_to_postgres(df, "tickets_by_type", "overwrite")


def write_by_priority(df: DataFrame, batch_id: int):
    """
    Write aggregations by priority to PostgreSQL.
    If write fails, next batch rewrites everything (state store).

    :param df: Aggregation by priority dataframe
    :type df: DataFrame
    :param batch_id: Batch ID
    :type batch_id: int
    """

    count = df.count()
    if count == 0:
        return

    logger.info("Aggregation by priority (batch %d):", batch_id)
    for row in df.collect():
        logger.info(
            "  %-10s | Count: %d | From: %s | To: %s",
            row["priority"],
            row["ticket_count"],
            row["earliest_ticket"],
            row["latest_ticket"],
        )

    write_to_postgres(df, "tickets_by_priority", "overwrite")


def main():
    """
    Entry point.
    """
    spark = create_spark_session()
    schema = get_ticket_schema()

    # Read data
    raw_stream = read_from_redpanda(spark)

    # Transform data
    enriched = transform_tickets( raw_stream, schema)

    # Watermark: ignore events arriving more than 1 hour late
    enriched = enriched.withWatermark("created_at", "1 hour")

    by_type_stream = (
        enriched
        .groupBy("request_type", "support_team")
        .agg(
            sF.count("*").alias("ticket_count"),
            sF.avg("priority_level").alias("avg_priority"),
        )
    )

    by_priority_stream = (
        enriched
        .groupBy("priority")
        .agg(
            sF.count("*").alias("ticket_count"),
            sF.min("created_at").alias("earliest_ticket"),
            sF.max("created_at").alias("latest_ticket"),
        )
    )

    logger.info("Starting streaming queries...")

    tickets_query = (
        enriched.writeStream
        .outputMode("append")
        .foreachBatch(write_enriched_tickets)
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/tickets")
        .start()
    )

    by_type_query = (
        by_type_stream.writeStream
        .outputMode("complete")
        .foreachBatch(write_by_type)
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/by_type")
        .start()
    )

    by_priority_query = (
        by_priority_stream.writeStream
        .outputMode("complete")
        .foreachBatch(write_by_priority)
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/by_priority")
        .start()
    )

    logger.info("All streaming queries started. Waiting for data...")

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        logger.info("Stopping streaming queries...")
        tickets_query.stop()
        by_type_query.stop()
        by_priority_query.stop()
        spark.stop()
        logger.info("Stopped.")


if __name__ == "__main__":
    main()
