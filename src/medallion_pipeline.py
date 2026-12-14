"""Batch PySpark pipeline for sales CSV files stored on S3."""

import argparse
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

REQUIRED_COLUMNS = ("order_id", "customer_id", "amount", "order_date")
HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_BUNDLE_VERSION = "1.12.262"


def build_spark(app_name: str, region: str) -> SparkSession:
    packages = (
        f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION},"
        "com.amazonaws:aws-java-sdk-bundle:"
        f"{AWS_SDK_BUNDLE_VERSION}"
    )
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", packages)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .getOrCreate()
    )


def read_bronze(spark: SparkSession, input_path: str) -> DataFrame:
    raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("mode", "FAILFAST")
        .csv(input_path)
    )
    missing = sorted(set(REQUIRED_COLUMNS) - set(raw.columns))
    if missing:
        raise ValueError(f"Input CSV is missing required columns: {', '.join(missing)}")

    return raw.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.input_file_name()
    )


def transform_silver(bronze: DataFrame) -> Tuple[DataFrame, DataFrame]:
    cleaned = bronze
    for column_name, data_type in bronze.dtypes:
        if data_type == "string" and not column_name.startswith("_"):
            cleaned = cleaned.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None).cast("string"),
                ).otherwise(F.trim(F.col(column_name))),
            )

    typed = (
        cleaned.withColumn("amount", F.col("amount").cast("decimal(18,2)"))
        .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    )
    valid_condition = F.coalesce(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("amount").isNotNull()
        & F.col("order_date").isNotNull(),
        F.lit(False),
    )
    valid = typed.filter(valid_condition).dropDuplicates(["order_id"])
    rejects = typed.filter(~valid_condition)
    return valid, rejects


def transform_gold(silver: DataFrame) -> DataFrame:
    return (
        silver.withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
        .groupBy("customer_id", "order_month")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("amount").alias("total_revenue"),
            F.avg("amount").alias("average_order_value"),
        )
    )


def write_parquet(dataframe: DataFrame, path: str) -> None:
    dataframe.write.mode("overwrite").parquet(path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Input CSV path, e.g. s3a://bucket/file.csv")
    parser.add_argument("--output", required=True, help="Output base path, e.g. s3a://bucket/warehouse/sales")
    parser.add_argument("--region", default="us-east-1", help="AWS region for S3 access")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = build_spark("sales-medallion-pipeline", args.region)
    try:
        bronze = read_bronze(spark, args.input)
        silver, rejects = transform_silver(bronze)
        gold = transform_gold(silver)

        write_parquet(bronze, f"{args.output.rstrip('/')}/bronze")
        write_parquet(silver, f"{args.output.rstrip('/')}/silver")
        write_parquet(rejects, f"{args.output.rstrip('/')}/silver_rejects")
        write_parquet(gold, f"{args.output.rstrip('/')}/gold")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
