#!/usr/bin/env python3
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, sum, when
from pyspark.sql.window import Window
from pyspark.sql.functions import rank
from pyspark.sql.types import StructType, StructField, StringType, MapType

spark = SparkSession.builder \
    .appName("SocialMediaInfluencerRanker") \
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

print("Connecting to Kafka stream for influencer ranking...")

raw_kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "capstone-kafka-1:29092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "earliest") \
    .load()

string_stream = raw_kafka_stream.selectExpr("CAST(value AS STRING) as json_payload")
parsed_stream = string_stream.withColumn("parsed_data", from_json(col("json_payload"), event_schema)) \
    .select("parsed_data.*")

metrics_df = parsed_stream.groupBy("user_id").agg(
    sum(when(col("event_type") == "LIKE", 1).otherwise(0)).alias("total_likes"),
    sum(when(col("event_type") == "COMMENT", 1).otherwise(0)).alias("total_comments"),
    sum(when(col("event_type") == "SHARE", 1).otherwise(0)).alias("total_shares")
)

scored_df = metrics_df.withColumn(
    "engagement_score",
    (col("total_likes") * 1) + (col("total_comments") * 2) + (col("total_shares") * 3)
)

def write_to_ranking_snowflake(df, batch_id):
    if df.count() > 0:
        window_spec = Window.orderBy(col("engagement_score").desc())
        ranked_df = df.withColumn("influencer_rank", rank().over(window_spec)) \
            .withColumn("calculated_at", current_timestamp())
        
        print(f"Updating influencer rankings ({ranked_df.count()} creators)...")
        
        ranked_df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**snowflake_options) \
            .option("dbtable", "INFLUENCER_RANKING") \
            .mode("overwrite") \
            .save()

query_ranking = scored_df.writeStream \
    .foreachBatch(write_to_ranking_snowflake) \
    .outputMode("complete") \
    .option("checkpointLocation", "/tmp/spark_influencer_checkpoint") \
    .start()

print("Influencer ranking engine online...")
query_ranking.awaitTermination()