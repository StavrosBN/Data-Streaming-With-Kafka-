from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType

# 1. Ορισμός του Schema
schema = StructType() \
    .add("name", StringType()) \
    .add("dn", IntegerType()) \
    .add("orig", StringType()) \
    .add("dest", StringType()) \
    .add("t", DoubleType()) \
    .add("link", StringType()) \
    .add("x", DoubleType()) \
    .add("s", DoubleType()) \
    .add("v", DoubleType())


# 2. Δημιουργία Spark Session
spark = (
    SparkSession.builder
    .appName("UXSIM-Consumer")
    .master("spark://spark-master:7077")
    .config("spark.mongodb.write.connection.uri", "mongodb://mongo:27017")
    .getOrCreate()
)

# 3. Σύνδεση στον Redpanda (Kafka-compatible)
df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "redpanda:9092")
    .option("subscribe", "vehicle_positions")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Parsing του JSON και Μετασχηματισμός
parsed = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*") \
 .withColumnRenamed("t", "time") \
 .withColumnRenamed("v", "speed")


# 5. Υπολογισμός Στατιστικών ανά Ακμή (link) και Χρόνο (t)
stats = (
    parsed.groupBy("time", "link")
    .agg(
        count("*").alias("vcount"),
        avg("speed").alias("vspeed")
    )
)


# 6α. Αποθήκευση στη MongoDB των αρχικών δεδομένων
query_raw = (
    parsed.writeStream
    .foreachBatch(lambda batch_df, epoch_id: batch_df.write.format("mongodb")
                  .option("spark.mongodb.write.connection.uri", "mongodb://mongo:27017/traffic.raw_data")
                  .mode("append")
                  .save())
    .outputMode("append")
    .start()
)
    

# 6β. Αποθήκευση στη MongoDB των επεξεργασμένων δεδομένων 
query_mongo = (
    stats.writeStream
    .foreachBatch(lambda batch_df, epoch_id: batch_df.write.format("mongodb")
                  .option("spark.mongodb.write.connection.uri", "mongodb://mongo:27017/traffic.stats")
                  .mode("append")
                  .save())
    .outputMode("update")
    .start()
)


# 7. Προβολή στην κονσόλα για debugging 
query_console = (
    stats.writeStream
    .format("console")
    .outputMode("update")
    .start()
)


# Αναμονή για τον τερματισμό όλων των queries
spark.streams.awaitAnyTermination()