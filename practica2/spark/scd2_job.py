"""Kafka (Debezium JSON) -> SCD Type 2 в Iceberg. Микробатч каждые 10 сек.
В каждом батче для ключа упорядочиваем события по ts_ms,
valid_to версии = ts следующего события (lead). Затем:
 1) закрываем текущую открытую версию ключа (valid_to = ts первого события батча),
 2) вставляем новые версии. op='d' новую версию не создаёт, только закрывает предыдущую."""
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import *

spark = (SparkSession.builder.appName("scd2")
  .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
  .config("spark.sql.catalog.lh", "org.apache.iceberg.spark.SparkCatalog")
  .config("spark.sql.catalog.lh.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
  .config("spark.sql.catalog.lh.uri", "jdbc:postgresql://catalog-db:5432/iceberg")
  .config("spark.sql.catalog.lh.jdbc.user", "iceberg")
  .config("spark.sql.catalog.lh.jdbc.password", "iceberg")
  .config("spark.sql.catalog.lh.warehouse", "s3://warehouse/")
  .config("spark.sql.catalog.lh.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
  .config("spark.sql.catalog.lh.s3.endpoint", "http://minio:9000")
  .config("spark.sql.catalog.lh.s3.path-style-access", "true")
  .config("spark.sql.catalog.lh.client.region", "us-east-1")
  .getOrCreate())

spark.sql("CREATE NAMESPACE IF NOT EXISTS lh.dwh")
spark.sql("""CREATE TABLE IF NOT EXISTS lh.dwh.dim_account_scd2 (
  account_id INT, owner_name STRING, address STRING, status STRING,
  valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN) USING iceberg""")

row = StructType([StructField("account_id", IntegerType()), StructField("owner_name", StringType()),
                  StructField("address", StringType()), StructField("status", StringType())])
schema = StructType([StructField("op", StringType()), StructField("ts_ms", LongType()),
                     StructField("before", row), StructField("after", row)])

def apply_batch(df, batch_id):
    if df.isEmpty():
        return
    ev = (df.select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*")
          .where("op is not null")
          .withColumn("data", F.when(F.col("op") == "d", F.col("before")).otherwise(F.col("after")))
          .select("op", F.col("data.*"), (F.col("ts_ms") / 1000).cast("timestamp").alias("ts")))
    w = Window.partitionBy("account_id").orderBy("ts")
    ev = ev.withColumn("valid_to", F.lead("ts").over(w))
    versions = (ev.where("op != 'd'")
                .select("account_id", "owner_name", "address", "status",
                        F.col("ts").alias("valid_from"), "valid_to",
                        F.col("valid_to").isNull().alias("is_current")))
    ev.groupBy("account_id").agg(F.min("ts").alias("first_ts")).createOrReplaceTempView("batch_keys")
    df.sparkSession.sql("""MERGE INTO lh.dwh.dim_account_scd2 t USING batch_keys b
                 ON t.account_id = b.account_id AND t.is_current = true
                 WHEN MATCHED THEN UPDATE SET t.valid_to = b.first_ts, t.is_current = false""")
    versions.writeTo("lh.dwh.dim_account_scd2").append()

(spark.readStream.format("kafka")
  .option("kafka.bootstrap.servers", "kafka:9092")
  .option("subscribe", "pg.public.accounts")
  .option("startingOffsets", "earliest").load()
  .writeStream.foreachBatch(apply_batch)
  .option("checkpointLocation", "/checkpoint/scd2")
  .trigger(processingTime="10 seconds").start().awaitTermination())
