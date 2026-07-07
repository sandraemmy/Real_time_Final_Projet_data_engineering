#!/usr/bin/env python3
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, window, lit
from pyspark.sql.types import StructType, StructField, StringType, MapType

spark = SparkSession.builder \
    .appName("SocialMediaViralDetector") \
    .master("local[*]") \
    .config("pyspark.sql.session.timeZone", "UTC") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,net.snowflake:spark-snowflake_2.12:2.12.0-spark_3.4") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

event_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("target_id", StringType(), True),
    StructField("timestamp", StringType(), False),
    StructField("payload", MapType(StringType(), StringType()), True)
])

snowflake_options = {
    "sfURL": "UXRXRCI-JO51845.snowflakecomputing.com", 
    "sfUser": "SNGOING",
    "sfPassword": "Chr1str@seeeee",
    "sfDatabase": "SOCIAL_MEDIA_DB",
    "sfSchema": "RAW",
    "sfWarehouse": "COMPUTE_WH",
    "sfRole": "ACCOUNTADMIN"
}


print("Connecting to Kafka stream for viral detection...")

raw_kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "capstone-kafka-1:29092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "earliest") \
    .load()

string_stream = raw_kafka_stream.selectExpr("CAST(value AS STRING) as json_payload")
parsed_stream = string_stream.withColumn("parsed_data", from_json(col("json_payload"), event_schema)) \
    .select("parsed_data.*")

viral_base = parsed_stream \
    .filter(col("event_type") == "LIKE") \
    .withColumn("event_time", current_timestamp())

post_likes_window = viral_base.groupBy(
    window(col("event_time"), "5 minutes", "1 minute"),
    col("target_id").alias("post_id")
).count()


viral_alerts = post_likes_window.filter(col("count") > 500) \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("post_id"),
        col("count").alias("like_count"),
        lit("CRITICAL").alias("alert_level"),
        current_timestamp().alias("detected_at")
    )

def write_to_viral_snowflake(df, batch_id):
    if df.count() > 0:
        print(f"Viral content alert triggered ({df.count()} rows)! Writing to Snowflake...")
        df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**snowflake_options) \
            .option("dbtable", "VIRAL_POSTS") \
            .mode("append") \
            .save()

query_viral = viral_alerts.writeStream \
    .foreachBatch(write_to_viral_snowflake) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/spark_viral_checkpoint") \
    .start()

print("Viral detection system online and scanning...")
query_viral.awaitTermination()