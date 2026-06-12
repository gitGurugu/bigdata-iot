"""
MongoDB 结果存储模块

将 Spark SQL 分析结果写入 MongoDB，用于持久化存储和后续可视化查询。

存储设计：
    collection: machine_hourly_metrics  — 设备小时级指标
    collection: anomaly_records          — 异常记录
    collection: machine_health_score     — 设备健康评分
    collection: spark_performance_results — 性能实验结果
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, to_json, struct

import logging
import os

logger = logging.getLogger(__name__)


class MongoSink:
    """MongoDB 数据写入器"""

    def __init__(self, spark: SparkSession,
                 uri: str = "mongodb://mongodb:27017",
                 database: str = "iot_analysis"):
        """
        Args:
            spark: SparkSession
            uri: MongoDB 连接 URI
            database: 数据库名
        """
        self.spark = spark
        self.uri = uri
        self.database = database

    def write_dataframe(self, df: DataFrame,
                        collection: str,
                        mode: str = "overwrite") -> dict:
        """
        将 DataFrame 写入 MongoDB

        Args:
            df: 要写入的 DataFrame
            collection: 集合名
            mode: 写入模式

        Returns:
            写入统计
        """
        count = df.count()

        df.write \
            .format("mongo") \
            .mode(mode) \
            .option("uri", f"{self.uri}/{self.database}.{collection}") \
            .save()

        logger.info(f"写入 MongoDB: {self.database}.{collection}, {count} 条记录")
        return {
            "database": self.database,
            "collection": collection,
            "record_count": count,
            "status": "success"
        }

    def write_metrics(self, df: DataFrame):
        """写入设备指标"""
        return self.write_dataframe(df, "machine_hourly_metrics")

    def write_anomalies(self, df: DataFrame):
        """写入异常记录"""
        return self.write_dataframe(df, "anomaly_records")

    def write_health_scores(self, df: DataFrame):
        """写入健康评分"""
        return self.write_dataframe(df, "machine_health_score")

    def write_performance_results(self, df: DataFrame):
        """写入性能结果"""
        return self.write_dataframe(df, "spark_performance_results")

    def write_all_results(self, analysis_results: dict):
        """
        写入所有分析结果

        Args:
            analysis_results: 分析结果字典 {name: DataFrame}

        Returns:
            写入结果统计
        """
        results = {}

        collection_map = {
            "device_metrics": "device_metrics",
            "hourly_trend": "hourly_trend",
            "anomaly_records": "anomaly_records",
            "health_scores": "health_scores",
            "line_efficiency": "line_efficiency",
        }

        for name, df in analysis_results.items():
            coll = collection_map.get(name, name)
            try:
                r = self.write_dataframe(df, coll)
                results[name] = r
            except Exception as e:
                logger.error(f"写入 {name} 失败: {e}")
                results[name] = {"status": "error", "error": str(e)}

        return results


def main():
    """主入口"""
    print("=" * 60)
    print("🍃 MongoDB 结果存储")
    print("=" * 60)
    print("\n设计集合:")
    print("  machine_hourly_metrics   — 设备小时级指标")
    print("  anomaly_records          — 异常记录")
    print("  machine_health_score     — 设备健康评分")
    print("  spark_performance_results — 性能实验结果")
    print("\n运行方式: python mongodb_sink.py <parquet_path>")
    print("需要先启动 MongoDB 容器 (docker-compose up -d mongodb)")


if __name__ == "__main__":
    main()
