"""Experiment 5: compare query runtime with AQE disabled and enabled."""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import avg, count

from performance_tuning.common import timed_action, speedup


class AQEExperiment:
    def run(self, spark: SparkSession, df: DataFrame) -> dict:
        print("实验5: AQE 自适应执行")

        def workload():
            return df.groupBy("production_line", "date").agg(
                avg("energy_consumption").alias("avg_energy"),
                count("*").alias("record_count"),
            ).count()

        spark.conf.set("spark.sql.adaptive.enabled", "false")
        aqe_off = timed_action("aqe_off", workload)

        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        aqe_on = timed_action("aqe_on", workload)

        print(f"  AQE 关闭耗时: {aqe_off['duration_sec']}s")
        print(f"  AQE 开启耗时: {aqe_on['duration_sec']}s")

        return {
            "aqe_off": {
                "total_sec": aqe_off["duration_sec"],
                "row_count": aqe_off["result"],
            },
            "aqe_on": {
                "total_sec": aqe_on["duration_sec"],
                "row_count": aqe_on["result"],
            },
            "comparison": {
                "total_speedup": speedup(aqe_off["duration_sec"], aqe_on["duration_sec"]),
            },
        }
