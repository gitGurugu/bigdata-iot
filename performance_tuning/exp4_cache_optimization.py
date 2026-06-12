"""Experiment 4: compare repeated queries with and without cache."""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import avg, count, sum as spark_sum

from performance_tuning.common import timed_action, speedup


class CacheExperiment:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def _workload(self, df: DataFrame) -> int:
        a = df.groupBy("production_line").agg(avg("temperature")).count()
        b = df.groupBy("device_id").agg(avg("energy_consumption")).count()
        c = df.agg(spark_sum("production_count"), count("*")).collect()[0][1]
        return int(a + b + c)

    def run(self, df: DataFrame) -> dict:
        print("实验4: Cache 缓存优化")

        no_cache = timed_action("no_cache_workload", lambda: self._workload(df))

        cached_df = df.cache()
        cached_df.count()
        with_cache = timed_action("with_cache_workload", lambda: self._workload(cached_df))
        cached_df.unpersist()

        print(f"  无缓存耗时: {no_cache['duration_sec']}s")
        print(f"  有缓存耗时: {with_cache['duration_sec']}s")

        return {
            "no_cache": {
                "total_duration_sec": no_cache["duration_sec"],
            },
            "with_cache": {
                "total_duration_sec": with_cache["duration_sec"],
            },
            "comparison": {
                "speedup_factor": speedup(no_cache["duration_sec"], with_cache["duration_sec"]),
            },
        }
