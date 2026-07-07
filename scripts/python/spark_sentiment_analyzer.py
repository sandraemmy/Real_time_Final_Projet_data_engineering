import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, window, when, lit
from pyspark.sql.types import StructType, StructField, StringType, MapType

spark = SparkSession.builder \
    .appName("SocialMediaSentimentAnalyzer") \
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

print("Connecting to Kafka stream for sentiment analysis...")

raw_kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "capstone-kafka-1:29092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "earliest") \
    .load()

string_stream = raw_kafka_stream.selectExpr("CAST(value AS STRING) as json_payload")
parsed_stream = string_stream.withColumn("parsed_data", from_json(col("json_payload"), event_schema)) \
    .select("parsed_data.*")

comments_stream = parsed_stream \
    .filter(col("event_type") == "COMMENT") \
    .withColumn("event_time", current_timestamp())


text_col = col("payload.text")
sentiment_df = comments_stream.withColumn(
    "sentiment",
    when(text_col.rlike("(?i)(good|love|great|awesome|amazing|happy|best)"), "Positive")
    .when(text_col.rlike("(?i)(bad|hate|worst|sad|angry|broken|fail|terrible)"), "Negative")
    .otherwise("Neutral")
)

sentiment_trends = sentiment_df.groupBy(
    window(col("event_time"), "5 minutes", "1 minute"),
    col("sentiment")
).count() \
.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("sentiment"),
    col("count").alias("comment_count"),
    current_timestamp().alias("processed_at")
)

def write_to_sentiment_snowflake(df, batch_id):
    if df.count() > 0:
        print(f"Writing sentiment trends to Snowflake ({df.count()} rows)...")
        df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**snowflake_options) \
            .option("dbtable", "COMMENT_SENTIMENT") \
            .mode("append") \
            .save()

query_sentiment = sentiment_trends.writeStream \
    .foreachBatch(write_to_sentiment_snowflake) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/spark_sentiment_checkpoint") \
    .start()

print("Sentiment analysis engine active...")
query_sentiment.awaitTermination()