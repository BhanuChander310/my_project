from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("Orders-Kafka-Spark-ETL")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

BROKER = "localhost:9092"
BASE_URI = "file:///home/ubuntu/git_practice/my_project"

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", "orders_raw")
    .option("startingOffsets", "earliest")
    .load()
)

rows = raw.select(F.col("value").cast("string").alias("csv_row"))

rows = rows.filter(
    (F.col("csv_row").isNotNull())
    & (F.col("csv_row") != "order_id,user_id,country,amount,status,event_time")
)

parts = F.split(F.col("csv_row"), ",", 6)

parsed = rows.select(
    F.trim(parts.getItem(0)).alias("order_id"),
    F.trim(parts.getItem(1)).alias("user_id"),
    F.upper(F.trim(parts.getItem(2))).alias("country"),
    F.trim(parts.getItem(3)).cast("decimal(12,2)").alias("amount"),
    F.upper(F.trim(parts.getItem(4))).alias("status"),
    F.to_timestamp(F.trim(parts.getItem(5))).alias("event_time")
)

valid_statuses = F.array(*[F.lit(v) for v in ("PAID", "SHIPPED", "CANCELLED", "REFUNDED")])

validated = parsed.withColumn(
    "is_valid",
    (F.col("order_id") != "")
    & F.col("order_id").rlike("^[0-9]+$")
    & (F.col("user_id") != "")
    & F.col("user_id").rlike("^[0-9]+$")
    & (F.length(F.col("country")) == 2)
    & (F.col("amount") > 0)
    & F.col("status").isin("PAID", "SHIPPED", "CANCELLED", "REFUNDED")
    & F.col("event_time").isNotNull()
).withColumn("processing_time", F.current_timestamp())

valid = validated.filter(F.col("is_valid")).drop("is_valid")
invalid = validated.filter(~F.col("is_valid")).withColumn(
    "reason",
    F.concat_ws(";",
        F.when((F.col("order_id") == "") | ~F.col("order_id").rlike("^[0-9]+$"), F.lit("invalid_order_id")),
        F.when((F.col("user_id") == "") | ~F.col("user_id").rlike("^[0-9]+$"), F.lit("invalid_user_id")),
        F.when(F.length(F.col("country")) != 2, F.lit("invalid_country")),
        F.when(F.col("amount") <= 0, F.lit("invalid_amount")),
        F.when(~F.col("status").isin("PAID", "SHIPPED", "CANCELLED", "REFUNDED"), F.lit("invalid_status")),
        F.when(F.col("event_time").isNull(), F.lit("invalid_event_time"))
    )
)

clean_console = (
    valid.select("order_id", "user_id", "country", "amount", "status", "event_time")
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", BASE_URI + "/checkpoints/clean_console")
    .start()
)

clean_parquet = (
    valid.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", BASE_URI + "/data/clean_orders")
    .option("checkpointLocation", BASE_URI + "/checkpoints/clean_parquet")
    .partitionBy("country")
    .start()
)

clean_kafka = (
    valid.select(
        F.col("order_id").cast("string").alias("key"),
        F.to_json(F.struct(
            "order_id", "user_id", "country", "amount", "status", "event_time"
        )).alias("value")
    )
    .writeStream
    .format("kafka")
    .outputMode("append")
    .option("kafka.bootstrap.servers", BROKER)
    .option("topic", "orders_clean")
    .option("checkpointLocation", BASE_URI + "/checkpoints/clean_kafka")
    .start()
)

quarantine_console = (
    invalid.select("order_id", "user_id", "country", "amount", "status", "reason")
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", BASE_URI + "/checkpoints/quarantine_console")
    .start()
)

quarantine_kafka = (
    invalid.select(
        F.col("order_id").cast("string").alias("key"),
        F.to_json(F.struct(
            "order_id", "user_id", "country", "amount", "status", "event_time", "reason"
        )).alias("value")
    )
    .writeStream
    .format("kafka")
    .outputMode("append")
    .option("kafka.bootstrap.servers", BROKER)
    .option("topic", "orders_quarantine")
    .option("checkpointLocation", BASE_URI + "/checkpoints/quarantine_kafka")
    .start()
)

aggregates = (
    valid
    .withWatermark("event_time", "10 minutes")
    .groupBy(
        F.window("event_time", "1 minute"),
        "country",
        "status"
    )
    .agg(
        F.count("*").alias("order_count"),
        F.sum("amount").alias("total_amount")
    )
)

aggregate_console = (
    aggregates.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", "false")
    .option("checkpointLocation", BASE_URI + "/checkpoints/aggregates_console")
    .start()
)

spark.streams.awaitAnyTermination()
