"""Experiment 3: optional device partition experiment."""

import os

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col

from performance_tuning.common import timed_action, speedup


class MachinePartitionExperiment:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def run(self, df: DataFrame, output_path: str) -> dict:
        print("实验3: 设备分区读取性能")

        unpartitioned_path = os.path.join(output_path, "unpartitioned")
        partitioned_path = os.path.join(output_path, "partitioned_by_device")

        df.write.mode("overwrite").parquet(unpartitioned_path)
        df.write.mode("overwrite").partitionBy("device_id").parquet(partitioned_path)

        devices = [row["device_id"] for row in df.select("device_id").distinct().limit(3).collect()]
        speedups = []

        for device_id in devices:
            unpartitioned = timed_action(
                "read_unpartitioned_device",
                lambda device_id=device_id: self.spark.read.parquet(unpartitioned_path)
                .where(col("device_id") == device_id)
                .count(),
            )
            partitioned = timed_action(
                "read_partitioned_device",
                lambda device_id=device_id: self.spark.read.parquet(partitioned_path)
                .where(col("device_id") == device_id)
                .count(),
            )
            speedups.append(speedup(unpartitioned["duration_sec"], partitioned["duration_sec"]))

        avg_speedup = round(sum(speedups) / len(speedups), 4) if speedups else 0.0
        print(f"  平均加速比: {avg_speedup}x")

        return {
            "sample_devices": devices,
            "speedups": speedups,
            "avg_speedup": avg_speedup,
        }
