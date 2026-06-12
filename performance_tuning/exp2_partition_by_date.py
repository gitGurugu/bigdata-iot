"""Experiment 2: compare unpartitioned and date-partitioned Parquet reads."""

import os

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col

from performance_tuning.common import timed_action, speedup


class PartitionExperiment:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def run(self, df: DataFrame, output_path: str) -> dict:
        print("实验2: 日期分区读取性能")

        unpartitioned_path = os.path.join(output_path, "unpartitioned")
        partitioned_path = os.path.join(output_path, "partitioned_by_date")

        write_df = df.coalesce(4)

        timed_action(
            "write_unpartitioned",
            lambda: write_df.write.mode("overwrite").parquet(unpartitioned_path),
        )
        timed_action(
            "write_partitioned",
            lambda: write_df.write.mode("overwrite").partitionBy("date").parquet(partitioned_path),
        )

        first_date = df.select("date").where(col("date").isNotNull()).limit(1).collect()[0]["date"]

        unpartitioned = timed_action(
            "read_unpartitioned_single_day",
            lambda: self.spark.read.parquet(unpartitioned_path).where(col("date") == first_date).count(),
        )
        partitioned = timed_action(
            "read_partitioned_single_day",
            lambda: self.spark.read.parquet(partitioned_path).where(col("date") == first_date).count(),
        )

        print(f"  查询日期: {first_date}")
        print(f"  未分区耗时: {unpartitioned['duration_sec']}s")
        print(f"  日期分区耗时: {partitioned['duration_sec']}s")

        return {
            "output_path": output_path,
            "single_day": {
                "date": first_date,
                "row_count": partitioned["result"],
                "unpartitioned_sec": unpartitioned["duration_sec"],
                "partitioned_sec": partitioned["duration_sec"],
                "speedup": speedup(unpartitioned["duration_sec"], partitioned["duration_sec"]),
            },
        }
