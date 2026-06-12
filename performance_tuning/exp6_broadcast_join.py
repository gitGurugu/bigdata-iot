"""Experiment 6: compare normal join and broadcast join."""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import broadcast, col, lit, when

from performance_tuning.common import timed_action, speedup


class BroadcastJoinExperiment:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def _line_dimension(self, df: DataFrame) -> DataFrame:
        return df.select("production_line").distinct().withColumn(
            "line_type",
            when(col("production_line").contains("1"), lit("high_priority"))
            .otherwise(lit("standard")),
        )

    def run(self, df: DataFrame) -> dict:
        print("实验6: Broadcast Join 优化")

        dim = self._line_dimension(df)

        sort_merge = timed_action(
            "normal_join",
            lambda: df.join(dim, "production_line", "inner").count(),
        )
        broadcast_hash = timed_action(
            "broadcast_join",
            lambda: df.join(broadcast(dim), "production_line", "inner").count(),
        )

        print(f"  普通 Join 耗时: {sort_merge['duration_sec']}s")
        print(f"  Broadcast Join 耗时: {broadcast_hash['duration_sec']}s")

        return {
            "sort_merge_join": {
                "duration_sec": sort_merge["duration_sec"],
                "row_count": sort_merge["result"],
            },
            "broadcast_hash_join": {
                "duration_sec": broadcast_hash["duration_sec"],
                "row_count": broadcast_hash["result"],
            },
            "comparison": {
                "speedup_factor": speedup(sort_merge["duration_sec"], broadcast_hash["duration_sec"]),
            },
        }
