import os
os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder
         .appName("VentanaAlertas")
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
           .select(F.from_json(F.col("json"), schema).alias("d"))
           .select("d.*")
           .withColumn("event_time", F.to_timestamp(F.col("timestamp"))))

resultado = (alertas
             .withWatermark("event_time", "30 seconds")
             .groupBy(F.window(F.col("event_time"), "30 seconds", "10 seconds"),
                      F.col("sensor_id"))
             .agg(F.round(F.avg("temperatura"), 2).alias("temp_media")))

query = (resultado.writeStream
         .outputMode("update")
         .format("console")
         .option("truncate", "false")
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()