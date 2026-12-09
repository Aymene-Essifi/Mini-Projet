"""Configuration commune de Spark et Delta Lake."""

from __future__ import annotations

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_spark(app_name: str, kafka: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "localhost"))
        .config("spark.driver.bindAddress", "0.0.0.0")
    )
    extra_packages = (
        ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4"] if kafka else None
    )
    return configure_spark_with_delta_pip(
        builder, extra_packages=extra_packages
    ).getOrCreate()


def lakehouse_path(layer: str, table: str) -> str:
    return os.path.join(
        os.environ.get("DATA_ROOT", "/data"), "lakehouse", layer, table
    )