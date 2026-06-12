"""
模块二：时序趋势分析

回答的问题：
1. 温度、振动、能耗随时间如何变化？
2. 哪些时间段出现运行峰值？
3. 设备是否存在周期性波动？
4. 产线是否在某些时段压力更大？

对应 SQL 查询：时间分桶 + 窗口函数
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, avg, max as spark_max, min as spark_min, stddev,
    count, date_format, hour, window, round as spark_round,
    desc, lag, lead
)
from pyspark.sql.window import Window

import time
import logging

logger = logging.getLogger(__name__)


class TimeSeriesTrendAnalyzer:
    """时序趋势分析"""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def load_data(self, path: str) -> DataFrame:
        """加载 Parquet 数据"""
        return self.spark.read.parquet(path)

    def hourly_trend(self, df: DataFrame) -> DataFrame:
        """
        按小时聚合传感器趋势

        SQL:
            SELECT date_format(timestamp, 'yyyy-MM-dd HH') AS hour,
                   AVG(temperature) AS avg_temp,
                   MAX(temperature) AS max_temp,
                   AVG(vibration) AS avg_vibration,
                   AVG(energy_consumption) AS avg_energy
            FROM iot_sensor
            GROUP BY hour
            ORDER BY hour
        """
        return df.groupBy(
            date_format("timestamp", "yyyy-MM-dd HH").alias("hour")
        ).agg(
            spark_round(avg("temperature"), 2).alias("avg_temperature"),
            spark_round(spark_max("temperature"), 2).alias("max_temperature"),
            spark_round(spark_min("temperature"), 2).alias("min_temperature"),
            spark_round(avg("vibration"), 4).alias("avg_vibration"),
            spark_round(spark_max("vibration"), 4).alias("max_vibration"),
            spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
            count("*").alias("record_count")
        ).orderBy("hour")

    def device_hourly_trend(self, df: DataFrame,
                            device_id: str = None) -> DataFrame:
        """
        单台设备的小时级别趋势

        SQL:
            SELECT date_format(timestamp, 'yyyy-MM-dd HH') AS hour,
                   device_id,
                   AVG(temperature) AS avg_temp,
                   AVG(vibration) AS avg_vib
            FROM iot_sensor
            WHERE device_id = 'M001'
            GROUP BY hour, device_id
            ORDER BY hour
        """
        query = df.groupBy(
            date_format("timestamp", "yyyy-MM-dd HH").alias("hour"),
            "device_id"
        ).agg(
            spark_round(avg("temperature"), 2).alias("avg_temperature"),
            spark_round(spark_max("temperature"), 2).alias("max_temperature"),
            spark_round(avg("vibration"), 4).alias("avg_vibration"),
            spark_round(spark_max("vibration"), 4).alias("max_vibration"),
            spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
            count("*").alias("record_count")
        ).orderBy("hour")

        if device_id:
            query = query.filter(col("device_id") == device_id)

        return query

    def peak_hours_analysis(self, df: DataFrame) -> DataFrame:
        """
        峰值时段分析：找出温度最高的时段

        SQL:
            SELECT hour(timestamp) AS hour_of_day,
                   AVG(temperature) AS avg_temp,
                   COUNT(*) AS record_count
            FROM iot_sensor
            GROUP BY hour(timestamp)
            ORDER BY avg_temp DESC
        """
        return df.groupBy(
            hour("timestamp").alias("hour_of_day")
        ).agg(
            spark_round(avg("temperature"), 2).alias("avg_temperature"),
            spark_round(spark_max("temperature"), 2).alias("max_temperature"),
            spark_round(avg("vibration"), 4).alias("avg_vibration"),
            spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
            count("*").alias("record_count")
        ).orderBy(desc("avg_temperature"))

    def daily_cycle_pattern(self, df: DataFrame) -> DataFrame:
        """
        日周期模式：按小时分析全量数据，观察日周期

        使用窗口函数计算滑动平均
        """
        hourly = self.hourly_trend(df)

        # 使用窗口函数计算 3 小时滑动平均
        window_spec = Window.orderBy("hour").rowsBetween(-2, 0)

        result = hourly.withColumn(
            "smooth_avg_temp",
            spark_round(avg("avg_temperature").over(window_spec), 2)
        ).withColumn(
            "smooth_avg_vibration",
            spark_round(avg("avg_vibration").over(window_spec), 4)
        )

        return result

    def line_hourly_load(self, df: DataFrame) -> DataFrame:
        """
        产线小时级负载对比

        SQL:
            SELECT production_line,
                   hour(timestamp) AS hour_of_day,
                   AVG(energy_consumption) AS avg_energy
            FROM iot_sensor
            GROUP BY production_line, hour(timestamp)
            ORDER BY production_line, hour_of_day
        """
        return df.groupBy(
            "production_line",
            hour("timestamp").alias("hour_of_day")
        ).agg(
            spark_round(avg("temperature"), 2).alias("avg_temperature"),
            spark_round(avg("vibration"), 4).alias("avg_vibration"),
            spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
            spark_round(avg("production_quality"), 2).alias("avg_quality"),
            count("*").alias("record_count")
        ).orderBy("production_line", "hour_of_day")

    def full_trend_report(self, df: DataFrame, output_path: str = None) -> dict:
        """
        生成完整时序趋势分析报告
        """
        print("=" * 60)
        print("📈 模块二：时序趋势分析")
        print("=" * 60)

        # 1. 每小时趋势
        print("\n▶ 每小时传感器平均指标:")
        hourly = self.hourly_trend(df)
        hourly.show(n=20, truncate=False)

        # 2. 峰值时段
        print("\n▶ 峰值时段（按小时平均温度降序）:")
        peak = self.peak_hours_analysis(df)
        peak.show(n=24, truncate=False)

        # 3. 日周期平滑
        print("\n▶ 日周期模式（含 3 小时滑动平均，展示前20行）:")
        daily = self.daily_cycle_pattern(df)
        daily.show(n=20, truncate=False)

        # 4. 产线小时级负载
        print("\n▶ 产线小时级负载:")
        line_load = self.line_hourly_load(df)
        line_load.show(n=20, truncate=False)

        report = {
            "total_hours": hourly.count(),
            "peak_hour": peak.collect()[0]["hour_of_day"] if peak.count() > 0 else None,
            "peak_temp": peak.collect()[0]["avg_temperature"] if peak.count() > 0 else None,
        }

        # 保存结果
        if output_path:
            hourly.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/hourly_trend")
            line_load.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/line_hourly_load")

        return report


def main():
    """主入口"""
    from config.spark_config import create_spark_session

    spark = create_spark_session(app_name="Module2-TimeSeries-Trend")

    import sys
    input_path = sys.argv[1] if len(sys.argv) > 1 else "../data/clean_iot_data.parquet"
    output_path = sys.argv[2] if len(sys.argv) > 2 else "../data/analysis_results/module2"

    analyzer = TimeSeriesTrendAnalyzer(spark)
    df = analyzer.load_data(input_path)
    report = analyzer.full_trend_report(df, output_path)

    print("\n✅ 模块二分析完成")
    spark.stop()


if __name__ == "__main__":
    main()
