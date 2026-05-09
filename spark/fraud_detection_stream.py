from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import StructType, StringType, DoubleType

spark = SparkSession.builder \
    .appName("FraudDetectionStream") \
    .getOrCreate()

schema = StructType() \
    .add("user_id", StringType()) \
    .add("timestamp", StringType()) \
    .add("merchant_category", StringType()) \
    .add("amount", DoubleType()) \
    .add("location", StringType())

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "transactions") \
    .load()

transactions = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time", to_timestamp(col("timestamp")))

fraud_df = transactions.filter(
    (col("amount") > 5000) | (col("location") != "Sri Lanka")
)

query = fraud_df.writeStream \
    .outputMode("append") \
    .format("json") \
    .option("path", "/app/data/fraud_alerts") \
    .option("checkpointLocation", "/app/data/checkpoints/fraud") \
    .start()

valid_query = transactions.filter(
    (col("amount") <= 5000) & (col("location") == "Sri Lanka")
).writeStream \
    .outputMode("append") \
    .format("json") \
    .option("path", "/app/data/validated_transactions") \
    .option("checkpointLocation", "/app/data/checkpoints/valid") \
    .start()

query.awaitTermination()