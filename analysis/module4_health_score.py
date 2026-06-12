"""
模块四：设备健康评分

设计一个简单的综合评分系统，不需要机器学习。

评分方案：
    温度正常：+20
    振动正常：+20
    能耗正常：+20
    网络延迟正常：+20
    产品质量正常：+20

等级划分：
    80-100：健康
    60-80：关注
    40-60：预警
    0-40：危险
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, avg, count, when, sum as spark_sum,
    round as spark_round, desc, lit, max as spark_max
)

import time
import logging

logger = logging.getLogger(__name__)


class HealthScoreAnalyzer:
    """设备健康评分分析器"""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def load_data(self, path: str) -> DataFrame:
        """加载 Parquet 数据"""
        return self.spark.read.parquet(path)

    def calculate_health_scores(self, df: DataFrame) -> DataFrame:
        """
        计算每条记录的健康评分

        评分规则（匹配真实数据分布）：
          - temperature <= 70: +20, <=80: +10, >80: 0       (真实范围 30-90°C)
          - vibration <= 2.0: +20, <=3.5: +10, >3.5: 0     (真实范围 0.1-5.0 Hz)
          - energy_consumption <= 5.0: +20, <=8.0: +10, >8.0: 0  (真实范围 1.5-10 kW)
          - network_latency <= 20: +20, <=40: +10, >40: 0   (真实范围 1-50 ms)
          - production_quality >= 90: +20, >=60: +10, <60: 0

        Returns:
            包含健康评分的 DataFrame
        """
        score_df = df.withColumn(
            "temp_score",
            when(col("temperature") <= 70, lit(20))
            .when(col("temperature") <= 80, lit(10))
            .otherwise(lit(0))
        ).withColumn(
            "vibration_score",
            when(col("vibration") <= 2.0, lit(20))
            .when(col("vibration") <= 3.5, lit(10))
            .otherwise(lit(0))
        ).withColumn(
            "energy_score",
            when(col("energy_consumption") <= 5.0, lit(20))
            .when(col("energy_consumption") <= 8.0, lit(10))
            .otherwise(lit(0))
        ).withColumn(
            "latency_score",
            when(col("network_latency") <= 20, lit(20))
            .when(col("network_latency") <= 40, lit(10))
            .otherwise(lit(0))
        ).withColumn(
            "quality_score",
            when(col("production_quality") >= 90, lit(20))
            .when(col("production_quality") >= 60, lit(10))
            .otherwise(lit(0))
        )

        # 计算总分
        score_df = score_df.withColumn(
            "health_score",
            col("temp_score") + col("vibration_score") +
            col("energy_score") + col("latency_score") +
            col("quality_score")
        )

        # 等级划分
        score_df = score_df.withColumn(
            "health_level",
            when(col("health_score") >= 80, lit("健康"))
            .when(col("health_score") >= 60, lit("关注"))
            .when(col("health_score") >= 40, lit("预警"))
            .otherwise(lit("危险"))
        )

        return score_df

    def device_health_summary(self, health_df: DataFrame) -> DataFrame:
        """
        按设备汇总健康评分

        SQL:
            SELECT device_id,
                   AVG(health_score) AS avg_health_score,
                   COUNT(*) AS record_count
            FROM health_scores
            GROUP BY device_id
            ORDER BY avg_health_score
        """
        return health_df.groupBy("device_id") \
            .agg(
                spark_round(avg("health_score"), 2).alias("avg_health_score"),
                spark_round(avg("temp_score"), 2).alias("avg_temp_score"),
                spark_round(avg("vibration_score"), 2).alias("avg_vibration_score"),
                spark_round(avg("energy_score"), 2).alias("avg_energy_score"),
                spark_round(avg("latency_score"), 2).alias("avg_latency_score"),
                spark_round(avg("quality_score"), 2).alias("avg_quality_score"),
                count("*").alias("record_count")
            ) \
            .orderBy("avg_health_score")

    def health_level_distribution(self, health_df: DataFrame) -> DataFrame:
        """
        健康等级分布统计

        SQL:
            SELECT health_level, COUNT(*) AS count
            FROM health_scores
            GROUP BY health_level
            ORDER BY count DESC
        """
        return health_df.groupBy("health_level") \
            .agg(count("*").alias("count")) \
            .orderBy(desc("count"))

    def health_level_device_count(self, health_df: DataFrame) -> DataFrame:
        """
        各健康等级的设备数量

        SQL:
            SELECT health_level, COUNT(DISTINCT device_id) AS device_count
            FROM health_scores
            GROUP BY health_level
            ORDER BY device_count DESC
        """
        return health_df.groupBy("health_level") \
            .agg(count("device_id").alias("record_count")) \
            .orderBy(desc("record_count"))

    def unhealth_devices(self, health_df: DataFrame,
                         threshold: float = 60.0) -> DataFrame:
        """
        找出健康度较差的设备（平均分低于阈值）

        SQL:
            SELECT device_id, AVG(health_score) AS avg_score
            FROM health_scores
            GROUP BY device_id
            HAVING avg_score < 60
            ORDER BY avg_score
        """
        return health_df.groupBy("device_id") \
            .agg(
                spark_round(avg("health_score"), 2).alias("avg_health_score"),
                count("*").alias("anomaly_hours")
            ) \
            .filter(col("avg_health_score") < threshold) \
            .orderBy("avg_health_score")

    def full_health_report(self, df: DataFrame,
                           output_path: str = None) -> dict:
        """
        生成完整设备健康评分报告
        """
        print("=" * 60)
        print("❤️  模块四：设备健康评分")
        print("=" * 60)

        # 计算健康评分
        print("\n▶ 计算健康评分...")
        health_df = self.calculate_health_scores(df)
        total = health_df.count()

        # 健康等级分布
        print("\n▶ 健康等级分布:")
        level_dist = self.health_level_distribution(health_df)
        level_dist.show(truncate=False)

        # 各等级记录数
        print("\n▶ 各等级记录数:")
        level_device = self.health_level_device_count(health_df)
        level_device.show(truncate=False)

        # 设备健康汇总（按评分升序=最差排前）
        print("\n▶ 设备健康评分汇总（升序=最差排前）:")
        device_summary = self.device_health_summary(health_df)
        device_summary.show(n=15, truncate=False)

        # 不健康设备
        print("\n▶ 健康度较差设备（平均分 < 60）:")
        unhealthy = self.unhealth_devices(health_df)
        unhealthy.show(n=20, truncate=False)

        # 统计
        level_rows = level_dist.collect()
        health_stats = {
            level["health_level"]: level["count"]
            for level in level_rows
        }

        report = {
            "total_records": total,
            "avg_health_score": round(
                health_df.agg(avg("health_score")).collect()[0][0], 2
            ),
            "healthy_count": health_stats.get("健康", 0),
            "warning_count": health_stats.get("关注", 0),
            "alert_count": health_stats.get("预警", 0),
            "danger_count": health_stats.get("危险", 0),
            "unhealthy_device_count": unhealthy.count(),
        }

        print(f"\n📊 健康评分汇总:")
        print(f"  平均健康分: {report['avg_health_score']}")
        print(f"  健康: {report['healthy_count']:,}")
        print(f"  关注: {report['warning_count']:,}")
        print(f"  预警: {report['alert_count']:,}")
        print(f"  危险: {report['danger_count']:,}")

        # 保存结果
        if output_path:
            health_df.select(
                "timestamp", "device_id", "production_line",
                "temperature", "vibration", "energy_consumption",
                "health_score", "health_level"
            ).write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/health_scores")

            device_summary.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/device_health_summary")

        return report


def main():
    """主入口"""
    from config.spark_config import create_spark_session

    spark = create_spark_session(app_name="Module4-Health-Score")

    import sys
    input_path = sys.argv[1] if len(sys.argv) > 1 else "../data/clean_iot_data.parquet"
    output_path = sys.argv[2] if len(sys.argv) > 2 else "../data/analysis_results/module4"

    analyzer = HealthScoreAnalyzer(spark)
    df = analyzer.load_data(input_path)
    report = analyzer.full_health_report(df, output_path)

    print("\n✅ 模块四分析完成")
    spark.stop()


if __name__ == "__main__":
    main()
