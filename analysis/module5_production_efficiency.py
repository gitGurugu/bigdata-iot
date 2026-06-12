"""
模块五：生产效率分析

分析生产性能指标：
1. 不同设备 / 产线的产量对比
2. 生产质量评分变化
3. 网络延迟是否影响生产效率
4. 设备异常次数与产线效率之间的关系

这个模块是 Intelligent Manufacturing Dataset 相比普通 IoT 数据集的独特优势。
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, avg, sum as spark_sum, count, max as spark_max,
    min as spark_min, stddev, corr, round as spark_round,
    desc, when, lit, date_format
)

import time
import logging

logger = logging.getLogger(__name__)


class ProductionEfficiencyAnalyzer:
    """生产效率分析"""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def load_data(self, path: str) -> DataFrame:
        """加载 Parquet 数据"""
        return self.spark.read.parquet(path)

    def line_production_summary(self, df: DataFrame) -> DataFrame:
        """
        Q1: 按产线统计生产指标

        SQL:
            SELECT production_line,
                   SUM(production_count) AS total_output,
                   AVG(production_quality) AS avg_quality,
                   AVG(energy_consumption) AS avg_energy
            FROM iot_sensor
            GROUP BY production_line
            ORDER BY total_output DESC
        """
        return df.groupBy("production_line") \
            .agg(
                spark_sum("production_count").alias("total_output"),
                spark_round(avg("production_quality"), 2).alias("avg_quality"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
                spark_round(spark_sum("energy_consumption"), 2).alias("total_energy"),
                count("*").alias("record_count"),
                spark_round(avg("temperature"), 2).alias("avg_temperature")
            ) \
            .orderBy(desc("total_output"))

    def device_production_summary(self, df: DataFrame) -> DataFrame:
        """
        Q1: 按设备统计生产指标

        SQL:
            SELECT device_id, production_line,
                   SUM(production_count) AS total_output,
                   AVG(production_quality) AS avg_quality
            FROM iot_sensor
            GROUP BY device_id, production_line
            ORDER BY total_output DESC
        """
        return df.groupBy("device_id", "production_line") \
            .agg(
                spark_sum("production_count").alias("total_output"),
                spark_round(avg("production_quality"), 2).alias("avg_quality"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
                spark_round(avg("temperature"), 2).alias("avg_temperature"),
                count("*").alias("record_count")
            ) \
            .orderBy(desc("total_output"))

    def quality_trend(self, df: DataFrame) -> DataFrame:
        """
        Q2: 质量评分随时间变化

        SQL:
            SELECT date_format(timestamp, 'yyyy-MM-dd') AS date,
                   AVG(production_quality) AS avg_quality,
                   STDDEV(production_quality) AS quality_std
            FROM iot_sensor
            GROUP BY date
            ORDER BY date
        """
        return df.groupBy(
            date_format("timestamp", "yyyy-MM-dd").alias("date")
        ).agg(
            spark_round(avg("production_quality"), 2).alias("avg_quality"),
            spark_round(spark_min("production_quality"), 2).alias("min_quality"),
            spark_round(spark_max("production_quality"), 2).alias("max_quality"),
            spark_round(stddev("production_quality"), 2).alias("quality_stddev"),
            count("*").alias("record_count")
        ).orderBy("date")

    def latency_vs_quality(self, df: DataFrame) -> DataFrame:
        """
        Q3: 网络延迟与生产效率的关系

        将网络延迟分桶，比较不同延迟区间下的生产效率和质量
        (真实数据范围 1-50ms, 均值 25.6ms)

        SQL:
            SELECT CASE
                       WHEN network_latency < 15 THEN 'low'
                       WHEN network_latency < 35 THEN 'medium'
                       ELSE 'high'
                   END AS latency_level,
                   AVG(production_count) AS avg_output,
                   AVG(production_quality) AS avg_quality
            FROM iot_sensor
            GROUP BY latency_level
        """
        return df.withColumn(
            "latency_level",
            when(col("network_latency") < 15, lit("低延迟(<15ms)"))
            .when(col("network_latency") < 35, lit("中延迟(15-35ms)"))
            .otherwise(lit("高延迟(>35ms)"))
        ).groupBy("latency_level") \
            .agg(
                spark_round(avg("production_count"), 2).alias("avg_output"),
                spark_round(avg("production_quality"), 2).alias("avg_quality"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
                count("*").alias("record_count")
            ) \
            .orderBy("latency_level")

    def anomaly_impact_on_efficiency(self, df: DataFrame) -> DataFrame:
        """
        Q4: 异常次数与产线效率关系

        比较异常时段和正常时段的产出效率
        """
        # 定义异常标记（复用模块三的阈值）
        anomaly_df = df.withColumn(
            "is_anomaly_flag",
            when(
                (col("temperature") > 80) |
                (col("vibration") > 4.0) |
                (col("energy_consumption") > 9.0) |
                (col("defect_rate") > 8.0) |
                (col("error_rate") > 12.0),
                lit(1)
            ).otherwise(lit(0))
        )

        return anomaly_df.groupBy("is_anomaly_flag", "production_line") \
            .agg(
                spark_round(avg("production_count"), 2).alias("avg_output"),
                spark_round(avg("production_quality"), 2).alias("avg_quality"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy"),
                count("*").alias("record_count")
            ) \
            .orderBy("production_line", "is_anomaly_flag")

    def efficiency_ranking(self, df: DataFrame) -> DataFrame:
        """
        综合效率排名：产出 / 能耗比

        计算每个设备的单位能耗产出，评估能源利用效率
        """
        return df.groupBy("device_id", "production_line") \
            .agg(
                spark_sum("production_count").alias("total_output"),
                spark_round(spark_sum("energy_consumption"), 2).alias("total_energy"),
                spark_round(
                    spark_sum("production_count") /
                    when(spark_sum("energy_consumption") > 0,
                         spark_sum("energy_consumption")).otherwise(lit(1)),
                    4
                ).alias("output_per_energy"),
                spark_round(avg("production_quality"), 2).alias("avg_quality")
            ) \
            .orderBy(desc("output_per_energy"))

    def full_efficiency_report(self, df: DataFrame,
                               output_path: str = None) -> dict:
        """
        生成完整生产效率分析报告
        """
        print("=" * 60)
        print("🏭 模块五：生产效率分析")
        print("=" * 60)

        # 1. 产线生产统计
        print("\n▶ 各产线产量与质量对比:")
        line_summary = self.line_production_summary(df)
        line_summary.show(n=10, truncate=False)

        # 2. 设备生产统计
        print("\n▶ 各设备产量 Top-10:")
        device_summary = self.device_production_summary(df)
        device_summary.show(n=10, truncate=False)

        # 3. 质量趋势
        print("\n▶ 质量评分趋势（按日期）:")
        quality = self.quality_trend(df)
        quality.show(n=15, truncate=False)

        # 4. 延迟 vs 效率
        print("\n▶ 网络延迟与生产效率关系:")
        latency_eff = self.latency_vs_quality(df)
        latency_eff.show(truncate=False)

        # 5. 异常对效率的影响
        print("\n▶ 异常状态对产线效率的影响:")
        anomaly_impact = self.anomaly_impact_on_efficiency(df)
        anomaly_impact.show(n=10, truncate=False)

        # 6. 综合效率排名
        print("\n▶ 设备综合效率排名（产出/能耗比）:")
        efficiency = self.efficiency_ranking(df)
        efficiency.show(n=10, truncate=False)

        # 计算总体统计
        total_output = df.agg(spark_sum("production_count")).collect()[0][0]
        total_energy = df.agg(spark_sum("energy_consumption")).collect()[0][0]

        report = {
            "total_output": total_output or 0,
            "total_energy": round(total_energy or 0, 2),
            "efficiency_ratio": round(
                (total_output or 0) / (total_energy or 1), 4
            ),
            "avg_quality": round(
                df.agg(avg("production_quality")).collect()[0][0] or 0, 2
            ),
        }

        print(f"\n📊 生产效率总览:")
        print(f"  总产出: {report['total_output']:,} 件")
        print(f"  总能耗: {report['total_energy']:,.2f} kWh")
        print(f"  单位能耗产出: {report['efficiency_ratio']} 件/kWh")
        print(f"  平均质量分: {report['avg_quality']}")

        # 保存结果
        if output_path:
            line_summary.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/line_summary")
            efficiency.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/efficiency_ranking")

        return report


def main():
    """主入口"""
    from config.spark_config import create_spark_session

    spark = create_spark_session(app_name="Module5-Production-Efficiency")

    import sys
    input_path = sys.argv[1] if len(sys.argv) > 1 else "../data/clean_iot_data.parquet"
    output_path = sys.argv[2] if len(sys.argv) > 2 else "../data/analysis_results/module5"

    analyzer = ProductionEfficiencyAnalyzer(spark)
    df = analyzer.load_data(input_path)
    report = analyzer.full_efficiency_report(df, output_path)

    print("\n✅ 模块五分析完成")
    spark.stop()


if __name__ == "__main__":
    main()
