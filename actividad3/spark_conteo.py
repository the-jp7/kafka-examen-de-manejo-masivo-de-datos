import os
os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder
         .appName("ConteoAlertas")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

df = (spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "alertas-criticas")
      .option("startingOffsets", "latest")
      .load())

alertas = (df.selectExpr("CAST(value AS STRING) AS json")
           .select(from_json(col("json"), schema).alias("d"))
           .select("d.*"))

conteo = alertas.groupBy("sensor_id").count()

query = (conteo.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", "false")
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()