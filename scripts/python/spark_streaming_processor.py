#!/usr/bin/env python3
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, MapType
from pyspark.sql.functions import window, split, explode

spark = SparkSession.builder \
    .appName("SocialMediaStreamingProcessor") \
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

print(" Connexion au flux de streaming Apache Kafka.")

raw_kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "capstone-kafka-1:29092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "latest") \
    .load()

string_stream = raw_kafka_stream.selectExpr("CAST(value AS STRING) as json_payload")
parsed_stream = string_stream.withColumn("parsed_data", from_json(col("json_payload"), event_schema)) \
    .select("parsed_data.*")

clean_events = parsed_stream.filter(
    col("event_id").isNotNull() & 
    col("event_type").isNotNull() & 
    col("user_id").isNotNull()
)

print(" Chargement des tables de dimensions depuis Snowflake...")

user_dim_df = spark.read \
    .format("net.snowflake.spark.snowflake") \
    .options(**snowflake_options) \
    .option("dbtable", "USER_DIM") \
    .load()

post_dim_df = spark.read \
    .format("net.snowflake.spark.snowflake") \
    .options(**snowflake_options) \
    .option("dbtable", "POST_DIM") \
    .load()

print("Application de la logique d'enrichissement...")



enriched_with_users = clean_events.join(
    user_dim_df,
    clean_events["user_id"] == user_dim_df["USER_ID"],  
    "left"
).select(
    clean_events["event_id"],
    clean_events["event_type"],
    clean_events["user_id"],                        
    user_dim_df["USERNAME"],
    user_dim_df["COUNTRY"],
    user_dim_df["SEGMENT"].alias("user_segment"),
    clean_events["target_id"],
    clean_events["timestamp"]
)

curated_events = enriched_with_users.join(
    post_dim_df,
    enriched_with_users["target_id"] == post_dim_df["POST_ID"],
    "left"
).select(
    enriched_with_users["event_id"],
    enriched_with_users["event_type"],
    enriched_with_users["user_id"],
    enriched_with_users["USERNAME"].alias("username"),
    enriched_with_users["COUNTRY"].alias("country"),
    enriched_with_users["user_segment"],
    enriched_with_users["target_id"],
    post_dim_df["CATEGORY"].alias("post_category"),
    post_dim_df["LANGUAGE"].alias("post_language"),
    enriched_with_users["timestamp"].cast("timestamp").alias("event_timestamp"),
    current_timestamp().alias("processed_at")
)

def write_to_curated_snowflake(df, batch_id):
    if df.count() > 0:
        print(f" [Curated] Batch enrichi détecté : {df.count()} lignes. Envoi vers Snowflake...")
        df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**snowflake_options) \
            .option("dbtable", "CURATED_EVENTS") \
            .mode("append") \
            .save()
        print("✓ Données enrichies transférées avec succès !")

query_curated = curated_events.writeStream \
    .foreachBatch(write_to_curated_snowflake) \
    .option("checkpointLocation", "/tmp/spark_curated_checkpoint") \
    .start()

print("Pipeline d'enrichissement actif et connecté !")
query_curated.awaitTermination()