import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, window, lit
from pyspark.sql.types import StructType, StructField, StringType, MapType

spark = SparkSession.builder \
    .appName("SocialMediaAnalyticsProcessor") \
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


print("Connecting to Apache Kafka stream...")

raw_kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "capstone-kafka-1:29092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "earliest") \
    .load()

string_stream = raw_kafka_stream.selectExpr("CAST(value AS STRING) as json_payload")
parsed_stream = string_stream.withColumn("parsed_data", from_json(col("json_payload"), event_schema)) \
    .select("parsed_data.*")

analytics_base = parsed_stream \
    .withColumn("event_time", current_timestamp())

hashtags_df = analytics_base.select("event_time", col("event_type").alias("hashtag")) \
    .filter(col("hashtag").isNotNull())
    
    
def get_window_stream(df, duration_str, duration_int):
    return df.groupBy(
        window(col("event_time"), duration_str, "1 minute"),
        col("hashtag")
    ).count() \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        lit(duration_int).alias("window_duration_minutes"),
        col("hashtag"),
        col("count").alias("event_count"),
        current_timestamp().alias("processed_at")
    )

window_1min = get_window_stream(hashtags_df, "1 minute", 1)
window_5min = get_window_stream(hashtags_df, "5 minutes", 5)
window_15min = get_window_stream(hashtags_df, "15 minutes", 15)

trending_hashtags_stream = window_1min.union(window_5min).union(window_15min)

def write_to_analytics_snowflake(df, batch_id):
    if df.count() > 0:
        print(f"Sending batch to Snowflake ({df.count()} rows)...")
        df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**snowflake_options) \
            .option("dbtable", "TRENDING_HASHTAGS") \
            .mode("append") \
            .save()

query_analytics = trending_hashtags_stream.writeStream \
    .foreachBatch(write_to_analytics_snowflake) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/spark_analytics_checkpoint") \
    .start()

print("Analytics pipeline active and listening in UPDATE mode...")
query_analytics.awaitTermination()