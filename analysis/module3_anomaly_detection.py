"""
模块三：异常工况筛选

基于规则型异常检测，不需要机器学习模型。

异常规则（匹配真实数据集 Intelligent Manufacturing Dataset 的数据分布）：
    temperature > 80             (真实数据范围 30-90°C, 均值 60°C)
    vibration > 4.0              (真实数据范围 0.1-5.0 Hz, 均值 2.55)
    energy_consumption > 9.0     (真实数据范围 1.5-10 kW, 均值 5.75)
    network_latency > 45         (真实数据范围 1-50 ms, 均值 25.6)
    defect_rate > 8.0            (真实数据范围 0-10%, 均值 5.0)
    error_rate > 12.0            (真实数据范围 0-15%, 均值 7.5)
    maintenance_score > 0.9      (预测维护评分 > 0.9 表示需关注)

对应 SQL 查询：WHERE + 阈值条件 + 排序
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, avg, stddev, lit, when, count, desc,
    round as spark_round, max as spark_max, date_format
)
from pyspark.sql.types import StructType

import time
import logging

logger = logging.getLogger(__name__)


class AnomalyDetector:
    """异常工况检测器"""

    # 固定阈值（匹配真实数据分布）
    STATIC_THRESHOLDS = {
        "temperature": 80.0,           # °C, 均值60, σ=17, 80 ≈ μ+1.2σ
        "vibration": 4.0,              # Hz, 均值2.55, σ=1.4, 4.0 ≈ μ+1.0σ
        "energy_consumption": 9.0,     # kW, 均值5.75, σ=2.45, 9.0 ≈ μ+1.3σ
        "network_latency": 45.0,       # ms, 均值25.6, σ=14.1, 45 ≈ μ+1.4σ
        "defect_rate": 8.0,            # %, 均值5.0, σ=2.88, 8.0 ≈ μ+1.0σ
        "error_rate": 12.0,            # %, 均值7.5, σ=4.34, 12 ≈ μ+1.0σ
        "maintenance_score": 0.9,      # 0-1, 均值0.5
    }

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def load_data(self, path: str) -> DataFrame:
        """加载 Parquet 数据"""
        return self.spark.read.parquet(path)

    def static_threshold_anomaly(self, df: DataFrame) -> DataFrame:
        """
        基于固定阈值检测异常

        SQL:
            SELECT *
            FROM iot_sensor
            WHERE temperature > 80
               OR vibration > 4.0
               OR defect_rate > 8.0
               OR error_rate > 12.0
            ORDER BY timestamp
        """
        conditions = []
        for col_name, threshold in self.STATIC_THRESHOLDS.items():
            if col_name in df.columns:
                conditions.append(col(col_name) > threshold)

        if not conditions:
            raise ValueError("没有可用的传感器列进行异常检测")

        combined_condition = conditions[0]
        for cond in conditions[1:]:
            combined_condition = combined_condition | cond

        anomaly_df = df.filter(combined_condition)

        # 添加异常原因标签（按优先级第一个触发的原因）
        anomaly_df = anomaly_df.withColumn(
            "anomaly_reason",
            when(col("temperature") > self.STATIC_THRESHOLDS["temperature"], lit("高温"))
            .when(col("vibration") > self.STATIC_THRESHOLDS["vibration"], lit("振动过高"))
            .when(col("energy_consumption") > self.STATIC_THRESHOLDS["energy_consumption"], lit("能耗过高"))
            .when(col("defect_rate") > self.STATIC_THRESHOLDS["defect_rate"], lit("缺陷率过高"))
            .when(col("error_rate") > self.STATIC_THRESHOLDS["error_rate"], lit("错误率过高"))
            .when(col("network_latency") > self.STATIC_THRESHOLDS["network_latency"], lit("网络延迟过高"))
            .when(col("maintenance_score") > self.STATIC_THRESHOLDS["maintenance_score"], lit("维护评分过高"))
            .otherwise(lit("多重异常"))
        )

        return anomaly_df.orderBy(col("timestamp"))

    def dynamic_threshold_anomaly(self, df: DataFrame,
                                  std_multiplier: float = 2.0) -> DataFrame:
        """
        基于动态阈值（均值 + 2σ）检测异常

        Args:
            df: 输入 DataFrame
            std_multiplier: 标准差倍数

        Returns:
            异常 DataFrame
        """
        numeric_cols = [
            "temperature", "vibration", "energy_consumption",
            "network_latency", "defect_rate", "error_rate"
        ]

        anomaly_conditions = []
        for c in numeric_cols:
            if c not in df.columns:
                continue

            stats = df.select(
                avg(col(c)).alias("mean"),
                stddev(col(c)).alias("std")
            ).collect()[0]

            mean_val = stats["mean"]
            std_val = stats["std"]

            if std_val is None or std_val == 0:
                continue

            upper = mean_val + std_multiplier * std_val
            anomaly_conditions.append(
                (col(c) > upper, f"{c}_异常_高于{upper:.2f}")
            )

            logger.info(f"  {c}: 动态阈值 > {upper:.2f} (μ={mean_val:.2f}, σ={std_val:.2f})")

        if not anomaly_conditions:
            raise ValueError("没有可用的动态阈值条件")

        combined = anomaly_conditions[0][0]
        for cond, _ in anomaly_conditions[1:]:
            combined = combined | cond

        anomaly_df = df.filter(combined)
        return anomaly_df.orderBy(col("timestamp"))

    def device_anomaly_summary(self, anomaly_df: DataFrame) -> DataFrame:
        """
        按设备统计异常次数

        SQL:
            SELECT device_id, COUNT(*) AS anomaly_count
            FROM anomaly_records
            GROUP BY device_id
            ORDER BY anomaly_count DESC
        """
        return anomaly_df.groupBy("device_id") \
            .agg(
                count("*").alias("anomaly_count"),
                spark_round(avg("temperature"), 2).alias("avg_temp_anomaly"),
                spark_round(avg("vibration"), 4).alias("avg_vib_anomaly"),
                spark_round(avg("energy_consumption"), 2).alias("avg_energy_anomaly"),
                spark_round(avg("defect_rate"), 2).alias("avg_defect_rate"),
            ) \
            .orderBy(desc("anomaly_count"))

    def anomaly_by_reason(self, anomaly_df: DataFrame) -> DataFrame:
        """
        按异常原因统计

        SQL:
            SELECT anomaly_reason, COUNT(*) AS count
            FROM anomaly_records
            GROUP BY anomaly_reason
            ORDER BY count DESC
        """
        if "anomaly_reason" not in anomaly_df.columns:
            return anomaly_df.groupBy(lit("unknown").alias("anomaly_reason")) \
                .agg(count("*").alias("count"))

        return anomaly_df.groupBy("anomaly_reason") \
            .agg(count("*").alias("count")) \
            .orderBy(desc("count"))

    def anomaly_timeline(self, anomaly_df: DataFrame) -> DataFrame:
        """
        按日期统计异常频次

        SQL:
            SELECT date(timestamp) AS date,
                   COUNT(*) AS anomaly_count
            FROM anomaly_records
            GROUP BY date
            ORDER BY date
        """
        return anomaly_df.groupBy(
            date_format("timestamp", "yyyy-MM-dd").alias("date")
        ).agg(
            count("*").alias("anomaly_count")
        ).orderBy("date")

    def anomaly_by_line(self, anomaly_df: DataFrame) -> DataFrame:
        """
        按产线统计异常分布
        """
        if "production_line" not in anomaly_df.columns:
            return None
        return anomaly_df.groupBy("production_line") \
            .agg(
                count("*").alias("anomaly_count"),
                spark_round(avg("temperature"), 2).alias("avg_temp"),
            ) \
            .orderBy(desc("anomaly_count"))

    def full_anomaly_report(self, df: DataFrame,
                            output_path: str = None,
                            use_dynamic: bool = False) -> dict:
        """
        生成完整异常工况筛选报告

        Args:
            df: 输入 DataFrame
            output_path: 输出路径
            use_dynamic: 是否使用动态阈值 (2σ)

        Returns:
            报告数据字典
        """
        print("=" * 60)
        print("⚠️  模块三：异常工况筛选")
        print("=" * 60)

        total = df.count()

        print("\n▶ 执行异常检测...")
        start = time.time()

        if use_dynamic:
            anomaly_df = self.dynamic_threshold_anomaly(df)
            method = "动态阈值 (2σ)"
        else:
            anomaly_df = self.static_threshold_anomaly(df)
            method = "固定阈值"

        elapsed = time.time() - start
        anomaly_count = anomaly_df.count()
        anomaly_ratio = anomaly_count / total * 100 if total > 0 else 0

        print(f"\n  检测方法: {method}")
        print(f"  总记录数: {total:,}")
        print(f"  异常记录: {anomaly_count:,} ({anomaly_ratio:.2f}%)")
        print(f"  耗时: {elapsed:.2f}s")

        # 异常示例
        print(f"\n▶ 异常记录示例:")
        display_cols = [c for c in [
            "timestamp", "device_id", "production_line",
            "temperature", "vibration", "energy_consumption",
            "defect_rate", "error_rate", "anomaly_reason"
        ] if c in anomaly_df.columns]
        anomaly_df.select(*display_cols).show(n=10, truncate=False)

        # 设备统计
        print(f"\n▶ 设备异常次数 Top-10:")
        device_summary = self.device_anomaly_summary(anomaly_df)
        device_summary.show(n=10, truncate=False)

        # 原因分布
        print(f"\n▶ 异常原因分布:")
        reason_summary = self.anomaly_by_reason(anomaly_df)
        reason_summary.show(truncate=False)

        # 按日期
        print(f"\n▶ 异常记录时间线:")
        timeline = self.anomaly_timeline(anomaly_df)
        timeline.show(n=15, truncate=False)

        # 按产线
        print(f"\n▶ 产线异常分布:")
        line_anomaly = self.anomaly_by_line(anomaly_df)
        if line_anomaly:
            line_anomaly.show(n=10, truncate=False)

        report = {
            "total_records": total,
            "anomaly_count": anomaly_count,
            "anomaly_ratio": round(anomaly_ratio, 2),
            "detection_method": method,
            "elapsed_sec": round(elapsed, 2),
        }

        if output_path:
            anomaly_df.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/anomaly_records")
            device_summary.write.mode("overwrite") \
                .option("header", "true") \
                .csv(f"{output_path}/device_anomaly_summary")

        return report


def main():
    """主入口"""
    from config.spark_config import create_spark_session

    spark = create_spark_session(app_name="Module3-Anomaly-Detection")

    import sys
    input_path = sys.argv[1] if len(sys.argv) > 1 else "../data/clean_iot_data.parquet"
    output_path = sys.argv[2] if len(sys.argv) > 2 else "../data/analysis_results/module3"

    analyzer = AnomalyDetector(spark)
    df = analyzer.load_data(input_path)
    report = analyzer.full_anomaly_report(df, output_path)

    print("\n✅ 模块三分析完成")
    spark.stop()


if __name__ == "__main__":
    main()
