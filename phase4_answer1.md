## Part 1: Apache NiFi (Q1 - Q5)

### Q1.
A FlowFile is the fundamental  unit of data moving through NiFi. It represents a single piece of data picked up or created by the system.
* **Two Main Components:**
  1. **Attributes:** Metadata stored as key/value pairs (e.g., `filename`, `uuid`). They are kept in-memory for fast routing decisions.
  2. **Content:** The actual payload (the bytes of data). It is safely written and managed on disk inside the *Content Repository*.
* **Processor Failure Behavior:** If a processor fails to process a FlowFile, the FlowFile is retained in the upstream queue. It is typically routed to a `failure` relationship queue, allowing for automated retries, error logging, or redirection to a Dead Letter Queue (DLQ) without losing any data.

### Q2.
* **Processor Chain:** `GetFile` ➔ `SplitText` ➔ `UpdateAttribute` ➔ `PutFile`
* **Key Configuration:**
  * **SplitText:** Set *Line Split Count* to `1` to isolate each row.
  * **UpdateAttribute:** Add a new property to rename the file dynamically using NiFi Expression Language:
    * `filename` = `row_${fragment.index}.txt`
  * **PutFile:** Configure the *Directory* property to point to your local destination folder.

### Q3.
* **Back Pressure Object Threshold:** Limits the **total number of FlowFiles** allowed in a connection queue before the upstream processor is paused (e.g., 10,000 objects).
  * *When to tune:* Increase this when dealing with millions of small metadata events/files to prevent unnecessary pipeline bottlenecks.
* **Back Pressure Data Size Threshold:** Limits the **total cumulative volume of data** allowed in a connection queue (e.g., 1 GB).
  * *When to tune:* Increase or strict-tune this when handling very large files (e.g., heavy video files, massive database backups) to protect disk and memory allocation.

### Q4.
* **Architecture:**
  1. **InvokeHTTP:** Set *Scheduling Strategy* to `Timer Driven` and *Run Schedule* to `5 mins`.
  2. **SplitJson:** Use JSONPath expression `$.*` to break the extracted JSON array into individual records.
  3. **EvaluateJsonPath:** Extract the status field into a FlowFile attribute named `status` using `$.status`.
  4. **RouteOnAttribute:** Add a property rule: `error_route` = `${status:equals('ERROR')}`.
  5. **PutFile (Alerts):** Connected to the `error_route` relationship.
  6. **PutFile (Success):** Connected to the `unmatched` relationship.

### Q5.
* **Flow Pipeline:** `ConsumeKafka` ➔ `MergeContent` ➔ `PutHDFS`
* **MergeContent Configuration:**
  * *Merge Strategy:* `Bin-Packing`
  * *Merge Format:* `JSON` (or wrappers)
  * *Minimum Number of Entries:* `1000`
  * *Max Bin Age:* `10 seconds`
* **Failure Handling Strategies:**
  * Roll back the Kafka offset session if `ConsumeKafka` crashes before routing.
  * Route the `failure` connection of `PutHDFS` to a local file system backup directory (Cold Storage) or a retry queue with exponential backoff to avoid data loss during HDFS downtime.

## Part 2: Apache Kafka (Q6 - Q9)

### Q6.
* **Broker:** A single physical or virtual server instance that stores and serves data within a Kafka cluster.
* **Topic:** A logical category or feed name to which records are published (similar to a database table).
* **Partition:** A physical subdivision of a topic. Partitions allow for scale, distributed storage, and parallel processing.
* **Consumer Group:** A group of consumers that cooperate to consume data from a topic. Each partition is assigned to exactly one consumer within the group to avoid duplicate processing.

### Q7.
* **Initial State (3 Partitions, 5 Consumers):** 3 consumers will actively read from 1 partition each. The remaining **2 consumers will sit completely idle**, serving as hot standbys.
* **Adding 2 Partitions (Total = 5 Partitions):** Kafka's Group Coordinator triggers a **Rebalance**. The group pauses consumption briefly, computes a new partition assignment layout, and distributes the 5 partitions evenly across all 5 consumers. All consumers become active.

### Q8. Write a Python Kafka producer that reads rows from a CSV file and sends each row as a JSON message to a topic. Implement error handling and ensure at-least-once delivery using acks='all'.
```python
import csv
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all', 
    retries=5,  
    max_in_flight_requests_per_connection=1
)

try:
    with open('data.csv', mode='r', encoding='utf-8') as file:
        reader = csv.DictReader(file)
        for row in reader:
            future = producer.send('social_media_events', value=row)
            record_metadata = future.get(timeout=10)
except Exception as e:
    print(f"Critical error sending message to Kafka: {e}")
finally:
    producer.flush()
    producer.close()


### Q11. 
* **Code Implementation:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, rank
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("TopCityCustomers").getOrCreate()

orders = spark.read.parquet("orders.parquet")
customers = spark.read.parquet("customers.parquet")

joined_df = orders.join(customers, "customer_id")
aggregated_df = joined_df.groupBy("city", "customer_id", "name").agg(sum("amount").alias("total_spend"))

window_spec = Window.partitionBy("city").orderBy(col("total_spend").desc())
ranked_df = aggregated_df.withColumn("rank", rank().over(window_spec))

top_5_df = ranked_df.filter(col("rank") <= 5).drop("rank")
top_5_df.write.partitionBy("city").mode("overwrite").parquet("output/top_customers_by_city")

### Q12.
* **Code Implementation:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("SnowflakeRiskClassification").getOrCreate()
df = spark.read.json("large_dataset.json")

def classify_risk_score(score):
    if score >= 80: return "HIGH"
    elif score >= 40: return "MEDIUM"
    return "LOW"

risk_udf = udf(classify_risk_score, StringType())
classified_df = df.withColumn("risk_level", risk_udf(col("score")))

sf_options = { "sfURL": "...", "sfUser": "...", "sfPassword": "...", "sfDatabase": "..." }

for level in ["HIGH", "MEDIUM", "LOW"]:
    level_df = classified_df.filter(col("risk_level") == level)
    level_df.write \
        .format("net.snowflake.spark.snowflake") \
        .options(**sf_options) \
        .option("dbtable", f"RISK_CLASSIFICATION_{level}") \
        .mode("append") \
        .save()


### Q13. What is the difference between Spark Streaming (DStreams) and Structured Streaming?
* **DStreams (Legacy):** Relies on the old RDD API. It processes streams as a series of small, discrete time micro-batches. It evaluates data purely based on the clock time it arrives at the cluster (*Processing Time*), making late-data correction very complex.
* **Structured Streaming (Modern):** Built directly on the optimized Spark SQL and DataFrame APIs. It views a stream as an infinite, continuously appending table. It natively supports *Event Time* processing, watermarking, and ACID-compliant transactional sinks.

---

### Q14. 
* **Code Implementation:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window
from pyspark.sql.types import StructType, StringType, TimestampType

spark = SparkSession.builder.appName("PageViewsStreaming").getOrCreate()

schema = StructType() \
    .add("user_id", StringType()) \
    .add("page", StringType()) \
    .add("timestamp", TimestampType())

kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "page-views") \
    .load()

parsed_stream = kafka_stream \
    .selectExpr("CAST(value AS STRING) as json_val") \
    .select(from_json(col("json_val"), schema).alias("data")).select("data.*")

windowed_counts = parsed_stream.groupBy(
    window(col("timestamp"), "5 minutes"),
    col("page")
).count()

query = windowed_counts.writeStream \
    .format("console") \
    .outputMode("complete") \
    .start()

query.awaitTermination()

### Q14.
* **Code Implementation:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window
from pyspark.sql.types import StructType, StringType, TimestampType

spark = SparkSession.builder.appName("PageViewsStreaming").getOrCreate()

schema = StructType() \
    .add("user_id", StringType()) \
    .add("page", StringType()) \
    .add("timestamp", TimestampType())

kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "page-views") \
    .load()

parsed_stream = kafka_stream \
    .selectExpr("CAST(value AS STRING) as json_val") \
    .select(from_json(col("json_val"), schema).alias("data")).select("data.*")

windowed_counts = parsed_stream.groupBy(
    window(col("timestamp"), "5 minutes"),
    col("page")
).count()

query = windowed_counts.writeStream \
    .format("console") \
    .outputMode("complete") \
    .start()

query.awaitTermination()


### Q15. 
* **Handling Late Data:** Late-arriving data can be processed natively by incorporating **Watermarking** combined with an **Event Time** column in your operations.
* **Watermarking Definition:** Watermarking is a threshold configuration that tells Spark how far behind the maximum event time seen so far it should continue to accept data (e.g., `.withWatermark("timestamp", "10 minutes")`). If an event is late but falls within the watermark interval, Spark keeps the state open, updates the aggregate window, and sends the update to the output sink. If data arrives older than the watermark boundary, it is permanently discarded to free state memory.

### Q16.
* **Pipeline Architecture Steps:**
  1. Read the continuous stream from Kafka using `readStream`.
  2. Apply `.withWatermark("ts", "10 minutes")` to clean memory state.
  3. Use a 1-hour sliding window grouped by `sensor_id` to compute the rolling average and standard deviation (`stddev`) of temperature.
  4. Filter incoming streaming rows where `temperature > rolling_mean + (3 * rolling_stddev)`.
  5. Use the `.writeStream.foreachBatch(write_dual_sinks)` method to split the resulting anomaly DataFrame and write simultaneously to the Kafka alert topic and the Snowflake table.

### Q17.
* **Architecture Workflow:**
  1. **Apache NiFi:** `GetFile` fetches local sales CSVs ➔ `SplitText` isolates single rows ➔ `PublishKafka_2_6` pushes payloads to a `sales_events` topic.
  2. **Apache Kafka:** Acts as the high-throughput, decoupled distributed event buffer.
  3. **Apache Spark Structured Streaming:** `readStream` from Kafka ➔ Parse JSON schema ➔ Apply `groupBy(window(col("timestamp"), "2 minutes"), col("product_id")).agg(sum("amount"))`.
  4. **Snowflake Sink:** `.writeStream.foreachBatch(...)` appends aggregated rows securely using the Snowflake Spark Connector.
  5. **Power BI:** Connects directly via `DirectQuery` to the target Snowflake table, utilizing a native page refresh interval to automatically update sales charts every few seconds.

### Q18.
* **Production Architecture Selection:**
  * **Ingestion (Apache NiFi):** Ideal for edge computing at local point-of-sale systems. It provides visual, codeless flow management and robust backpressure controls to prevent network congestion.
  * **Streaming Buffer (Apache Kafka):** Serves as an un-crashable event backbone. It ensures high-throughput, fault-tolerant ingestion and decouples point-of-sale data generation from backend processing.
  * **Processing (Apache Spark Structured Streaming):** Selected for its production-grade scalability, native event-time handling, windowing metrics, and out-of-the-box ACID transactional support for enterprise storage.
  * **Storage (Snowflake Data Cloud):** Provides zero-management cloud data warehousing. Its distinct separation of storage and compute allows massive concurrent analytics queries without lagging stream writes.
  * **Visualization (Power BI):** The industry standard for enterprise BI, offering seamless `DirectQuery` integration to reflect real-time live business KPIs.

### Q19.
* **Technical Strategy Details:**
  * **Spark Streaming Configuration:** A `15-minute watermark` is enforced (`.withWatermark("timestamp", "15 minutes")`) on the event time column. The stream output mode is configured to `Update` mode.
  * **Data Pipeline Execution:** When data arrives up to 10 minutes late, Spark finds the matching older window state in its memory checkpoint, updates the aggregated values, and writes only that updated window row to Snowflake.
  * **Snowflake Schema Modeling:** The destination table is appended with an incremental ingestion timestamp column (`processed_at`) or tracked using Snowflake Stream tables to record every correction version.
  * **Power BI Visual Layout:** * *Main Visual:* A standard card or line chart filtering for the latest maximum state per time window to show accurate aggregates.
    * *Corrections History Visual:* A secondary matrix layout displaying `window_start` grouped by `processed_at`, showing how historical aggregates shifted over time as late records trickled in.
