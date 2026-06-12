"""
数据格式转换模块

将 CSV 格式的传感器数据转换为 Parquet 列式存储，
支持：
1. CSV → Parquet（全量转换）
2. Parquet 分区写入（按日期 / 设备）
3. Schema 推理与强制指定
4. 压缩策略配置
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)
import time
import logging

logger = logging.getLogger(__name__)


class DataConverter:
    """数据格式转换器"""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    # ========== 真实 Kaggle 数据集 Schema ==========
    REAL_SCHEMA = StructType([
        StructField("Timestamp", StringType(), True),
        StructField("Machine_ID", IntegerType(), True),
        StructField("Operation_Mode", StringType(), True),
        StructField("Temperature_C", DoubleType(), True),
        StructField("Vibration_Hz", DoubleType(), True),
        StructField("Power_Consumption_kW", DoubleType(), True),
        StructField("Network_Latency_ms", DoubleType(), True),
        StructField("Packet_Loss_%", DoubleType(), True),
        StructField("Quality_Control_Defect_Rate_%", DoubleType(), True),
        StructField("Production_Speed_units_per_hr", DoubleType(), True),
        StructField("Predictive_Maintenance_Score", DoubleType(), True),
        StructField("Error_Rate_%", DoubleType(), True),
        StructField("Efficiency_Status", StringType(), True),
    ])

    # ========== 清洗后规范 Schema ==========
    CANONICAL_SCHEMA = StructType([
        StructField("timestamp", TimestampType(), True),
        StructField("device_id", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("production_line", StringType(), True),
        StructField("status", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("vibration", DoubleType(), True),
        StructField("energy_consumption", DoubleType(), True),
        StructField("network_latency", DoubleType(), True),
        StructField("packet_loss", DoubleType(), True),
        StructField("defect_rate", DoubleType(), True),
        StructField("production_quality", DoubleType(), True),
        StructField("production_count", IntegerType(), True),
        StructField("production_speed", DoubleType(), True),
        StructField("maintenance_score", DoubleType(), True),
        StructField("error_rate", DoubleType(), True),
        StructField("efficiency_status", StringType(), True),
        StructField("is_anomaly", IntegerType(), True),
        StructField("date", StringType(), True),
        StructField("hour_of_day", IntegerType(), True),
        StructField("day_of_week", IntegerType(), True),
        StructField("year_month", StringType(), True),
    ])

    def csv_to_parquet(self,
                       csv_path: str,
                       parquet_path: str,
                       schema: StructType = None,
                       repartition: int = 4) -> dict:
        """
        CSV → Parquet 转换

        Args:
            csv_path: CSV 文件路径
            parquet_path: 输出 Parquet 路径
            schema: 预定义 Schema
            repartition: 输出分区数

        Returns:
            统计信息字典
        """
        start_time = time.time()

        reader = self.spark.read.csv(
            csv_path,
            header=True,
            inferSchema=(schema is None),
            multiLine=True,
            escape='"'
        )

        if schema:
            df = reader.schema(schema)
        else:
            df = reader

        # 重新分区
        if repartition > 0:
            df = df.repartition(repartition)

        df.write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .parquet(parquet_path)

        elapsed = time.time() - start_time
        file_count = self._count_files(parquet_path)
        file_size = self._get_dir_size(parquet_path)

        stats = {
            "input_path": csv_path,
            "output_path": parquet_path,
            "format": "Parquet (Snappy)",
            "row_count": df.count(),
            "file_count": file_count,
            "file_size_mb": round(file_size / (1024 * 1024), 2),
            "elapsed_sec": round(elapsed, 2),
            "throughput_rows_per_sec": int(df.count() / elapsed) if elapsed > 0 else 0,
        }

        logger.info(
            f"CSV → Parquet 转换完成: "
            f"{stats['row_count']:,} 行, "
            f"{stats['file_count']} 文件, "
            f"{stats['file_size_mb']} MB, "
            f"{stats['elapsed_sec']}s"
        )

        return stats

    def write_partitioned_by_date(self,
                                  df: DataFrame,
                                  output_path: str) -> dict:
        """按日期分区写入 Parquet"""
        start_time = time.time()
        df.write \
            .mode("overwrite") \
            .partitionBy("date") \
            .option("compression", "snappy") \
            .parquet(output_path)
        elapsed = time.time() - start_time
        return {
            "output_path": output_path,
            "partition_by": "date",
            "row_count": df.count(),
            "elapsed_sec": round(elapsed, 2),
        }

    def write_partitioned_by_machine(self,
                                     df: DataFrame,
                                     output_path: str) -> dict:
        """按设备编号分区写入 Parquet"""
        start_time = time.time()
        df.write \
            .mode("overwrite") \
            .partitionBy("device_id") \
            .option("compression", "snappy") \
            .parquet(output_path)
        elapsed = time.time() - start_time
        return {
            "output_path": output_path,
            "partition_by": "device_id",
            "partition_count": df.select("device_id").distinct().count(),
            "row_count": df.count(),
            "elapsed_sec": round(elapsed, 2),
        }

    def write_partitioned_by_line(self,
                                  df: DataFrame,
                                  output_path: str) -> dict:
        """按产线编号分区写入 Parquet"""
        start_time = time.time()
        df.write \
            .mode("overwrite") \
            .partitionBy("production_line") \
            .option("compression", "snappy") \
            .parquet(output_path)
        elapsed = time.time() - start_time
        return {
            "output_path": output_path,
            "partition_by": "production_line",
            "row_count": df.count(),
            "elapsed_sec": round(elapsed, 2),
        }

    @staticmethod
    def _count_files(path: str) -> int:
        """统计 Parquet 文件数量"""
        import subprocess, os
        try:
            count = 0
            for dirpath, _, filenames in os.walk(path):
                for f in filenames:
                    if f.endswith(".parquet"):
                        count += 1
            return count
        except Exception:
            return 0

    @staticmethod
    def _get_dir_size(path: str) -> int:
        """获取目录大小（字节）"""
        import subprocess, os
        try:
            total = 0
            for dirpath, _, filenames in os.walk(path):
                for f in filenames:
                    fp = os.path.join(dirpath, f)
                    total += os.path.getsize(fp)
            return total
        except Exception:
            return 0


def main():
    """主入口"""
    from config.spark_config import create_spark_session

    spark = create_spark_session(app_name="IoT-Data-Converter")

    converter = DataConverter(spark)

    import sys
    csv_path = sys.argv[1] if len(sys.argv) > 1 else "../data/manufacturing_6G_dataset.csv"
    parquet_path = sys.argv[2] if len(sys.argv) > 2 else "../data/manufacturing_6G_dataset.parquet"

    stats = converter.csv_to_parquet(csv_path, parquet_path)

    print("\n=== 转换统计 ===")
    for k, v in stats.items():
        print(f"  {k}: {v}")

    spark.stop()


if __name__ == "__main__":
    main()
