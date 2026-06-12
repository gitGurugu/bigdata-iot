"""Experiment 1: compare CSV and Parquet read performance."""

from pyspark.sql import SparkSession

from performance_tuning.common import timed_action, speedup


def run_experiment(csv_path: str, parquet_path: str, spark: SparkSession) -> dict:
    print("实验1: CSV vs Parquet 读取性能")
    print(f"  CSV: {csv_path}")
    print(f"  Parquet: {parquet_path}")

    def read_csv_count():
        df = spark.read.csv(csv_path, header=True, inferSchema=True, multiLine=True, escape='"')
        return df.count()

    def read_parquet_count():
        df = spark.read.parquet(parquet_path)
        return df.count()

    csv_result = timed_action("csv_read_count", read_csv_count)
    parquet_result = timed_action("parquet_read_count", read_parquet_count)

    print(f"  CSV 耗时: {csv_result['duration_sec']}s, 行数: {csv_result['result']}")
    print(f"  Parquet 耗时: {parquet_result['duration_sec']}s, 行数: {parquet_result['result']}")

    return {
        "csv": {
            "path": csv_path,
            "duration_sec": csv_result["duration_sec"],
            "row_count": csv_result["result"],
        },
        "parquet": {
            "path": parquet_path,
            "duration_sec": parquet_result["duration_sec"],
            "row_count": parquet_result["result"],
        },
        "comparison": {
            "speedup_factor": speedup(csv_result["duration_sec"], parquet_result["duration_sec"]),
        },
    }
