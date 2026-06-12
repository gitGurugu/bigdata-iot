"""
模块一：设备运行状态概览

回答的问题：
1. 每台设备的平均温度、平均振动、平均能耗是多少？
2. 哪些设备运行压力更高？
3. 哪些产线设备负载更重？
4. 不同设备状态下的传感器均值有什么差异？

对应 SQL 查询：GROUP BY + AVG + ORDER BY
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, avg, stddev, max as spark_max, min as spark_min,
    count, round as spark_round, when, desc
)

import time
import logging

logger = logging.getLogger(__name__)


class DeviceOverviewAnalyzer:
    """设备运行状态概览分析"""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def load_data(self, path: str) -> DataFrame:
        """加载 Parquet 数据"""
        return self.spark.read.parquet(path)

    def device_avg_metrics(self, df: DataFrame) -> DataFrame:
        """
        Q1: 每台设备的平均温度、振动、能耗

        SQL:
            SELECT device_id,
                   AVG(temperature) AS avg_temp,
                   AVG(vibration) AS avg_vibration,
                   AVG(energy_consumption) AS avg_energy
            FROM iot_sensor
            GROUP BY device_id
            ORDER BY avg_temp DESC
        """
        result = df.groupBy("device_id") \
            .agg(
                spark_round(avg("temperature"), 2).alias("avg_temperature"),
                spark_round(avg("vibration"), 4).alias("avg_vibration"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
                spark_round(avg("network_latency"), 2).alias("avg_latency"),
                spark_round(avg("production_quality"), 2).alias("avg_quality"),
                count("*").alias("record_count")
            ) \
            .orderBy(desc("avg_temperature"))

        return result

    def high_temp_devices(self, df: DataFrame,
                          threshold_temp: float = 75.0) -> DataFrame:
        """
        Q2: 哪些设备运行温度更高（平均温度超过阈值）

        SQL:
            SELECT device_id, AVG(temperature) AS avg_temp
            FROM iot_sensor
            GROUP BY device_id
            HAVING avg_temp > 75
            ORDER BY avg_temp DESC
        """
        return df.groupBy("device_id") \
            .agg(spark_round(avg("temperature"), 2).alias("avg_temp")) \
            .filter(col("avg_temp") > threshold_temp) \
            .orderBy(desc("avg_temp"))

    def line_load_analysis(self, df: DataFrame) -> DataFrame:
        """
        Q3: 各产线设备负载对比

        SQL:
            SELECT production_line,
                   AVG(temperature) AS avg_temp,
                   AVG(vibration) AS avg_vib,
                   AVG(energy_consumption) AS avg_energy,
                   COUNT(DISTINCT device_id) AS device_count
            FROM iot_sensor
            GROUP BY production_line
            ORDER BY avg_energy DESC
        """
        return df.groupBy("production_line") \
            .agg(
                spark_round(avg("temperature"), 2).alias("avg_temp"),
                spark_round(avg("vibration"), 4).alias("avg_vibration"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
                count("device_id").alias("record_count")
            ) \
            .orderBy(desc("avg_energy"))

    def status_comparison(self, df: DataFrame) -> DataFrame:
        """
        Q4: 不同设备状态下的传感器均值对比

        SQL:
            SELECT status,
                   AVG(temperature) AS avg_temp,
                   AVG(vibration) AS avg_vib,
                   AVG(energy_consumption) AS avg_energy,
                   COUNT(*) AS record_count
            FROM iot_sensor
            GROUP BY status
            ORDER BY record_count DESC
        """
        return df.groupBy("status") \
            .agg(
                spark_round(avg("temperature"), 2).alias("avg_temperature"),
                spark_round(avg("vibration"), 4).alias("avg_vibration"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
                spark_round(avg("network_latency"), 2).alias("avg_latency"),
                count("*").alias("record_count")
            ) \
            .orderBy(desc("record_count"))

    def full_overview_report(self, df: DataFrame, output_path: str = None) -> dict:
        """
        生成完整设备运行状态概览报告

        Args:
            df: 清洗后的 DataFrame
            output_path: 可选输出路径

        Returns:
            报告数据字典
        """
        print("=" * 60)
        print("📊 模块一：设备运行状态概览")
        print("=" * 60)

        # 1. 设备平均指标
        print("\n▶ 各设备平均运行指标（按温度降序）:")
        device_metrics = self.device_avg_metrics(df)
        device_metrics.show(n=10, truncate=False)

        # 2. 高温设备
        print("\n▶ 高负载设备（平均温度 > 75°C）:")
        high_pressure = self.high_temp_devices(df)
        high_pressure.show(n=20, truncate=False)

        # 3. 产线负载
        print("\n▶ 各产线负载对比:")
        line_load = self.line_load_analysis(df)
        line_load.show(n=10, truncate=False)

        # 4. 状态对比
        print("\n▶ 不同设备状态传感器均值对比:")
        status_comp = self.status_comparison(df)
        status_comp.show(truncate=False)

        top_devices = device_metrics.limit(5).collect()
        top_lines = line_load.limit(3).collect()

        report = {
            "total_devices": df.select("device_id").distinct().count(),
            "total_lines": df.select("production_line").distinct().count(),
            "top_hot_device": top_devices[0]["device_id"] if top_devices else None,
            "top_hot_temp": top_devices[0]["avg_temperature"] if top_devices else None,
            "top_line": top_lines[0]["production_line"] if top_lines else None,
            "device_metrics_path": output_path,
        }

        # 保存结果
        if output_path:
            device_metrics.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/device_metrics")
            line_load.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/line_load")
            status_comp.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/status_comparison")

        return report


def main():
    """主入口"""
    from config.spark_config import create_spark_session

    spark = create_spark_session(app_name="Module1-Device-Overview")

    import sys
    input_path = sys.argv[1] if len(sys.argv) > 1 else "../data/clean_iot_data.parquet"
    output_path = sys.argv[2] if len(sys.argv) > 2 else "../data/analysis_results/module1"

    analyzer = DeviceOverviewAnalyzer(spark)
    df = analyzer.load_data(input_path)
    report = analyzer.full_overview_report(df, output_path)

    print("\n✅ 模块一分析完成")
    spark.stop()


if __name__ == "__main__":
    main()
