"""
数据清洗模块

对工业 IoT 传感器数据进行分布式清洗：
1. 时间戳格式标准化
2. 缺失值处理（删除或填充）
3. 异常值过滤（传感器物理范围检查）
4. 重复记录去重
5. 字段名规范化（映射真实 Kaggle 字段名→规范名）
6. 新增派生字段（日期、小时、周几等）

输出: 清洗后的 Parquet 文件
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, date_format, dayofweek, hour, when,
    isnan, isnull, count, avg, stddev, lit, round as spark_round,
    floor, concat, lpad
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)

import logging

logger = logging.getLogger(__name__)


class IoTDataCleaner:
    """工业 IoT 传感器数据清洗器"""

    # =========== 真实 Kaggle 数据字段 → 规范字段名映射 ===========
    COLUMN_MAPPING = {
        "Timestamp": "timestamp",
        "Machine_ID": "machine_id_raw",  # Int, 后续转为 "M001" 格式
        "Operation_Mode": "status",
        "Temperature_C": "temperature",
        "Vibration_Hz": "vibration",
        "Power_Consumption_kW": "energy_consumption",
        "Network_Latency_ms": "network_latency",
        "Packet_Loss_%": "packet_loss",
        "Quality_Control_Defect_Rate_%": "defect_rate",
        "Production_Speed_units_per_hr": "production_speed",
        "Predictive_Maintenance_Score": "maintenance_score",
        "Error_Rate_%": "error_rate",
        "Efficiency_Status": "efficiency_status",
    }

    # 传感器物理合理范围（匹配真实数据分布）
    SENSOR_RANGES = {
        "temperature": (0.0, 150.0),           # °C, 真实范围 30-90
        "vibration": (0.0, 10.0),              # Hz, 真实范围 0.1-5.0
        "energy_consumption": (0.0, 20.0),     # kW, 真实范围 1.5-10
        "network_latency": (0.0, 100.0),       # ms, 真实范围 1-50
        "packet_loss": (0.0, 10.0),            # %, 真实范围 0-5
        "defect_rate": (0.0, 15.0),            # %, 真实范围 0-10
        "production_speed": (0.0, 1000.0),     # 件/小时, 真实范围 50-500
        "error_rate": (0.0, 25.0),             # %, 真实范围 0-15
        "maintenance_score": (0.0, 1.0),       # 0-1
    }

    # 有效设备状态（字段映射后转换为 RUNNING/IDLE/MAINTENANCE）
    VALID_STATUSES = {"RUNNING", "IDLE", "MAINTENANCE"}

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def map_columns_to_canonical(self, df: DataFrame) -> DataFrame:
        """
        将真实 Kaggle 字段名映射为规范字段名

        处理逻辑：
          - Timestamp → timestamp
          - Machine_ID (Int) → device_id (String, "M001")
          - Operation_Mode → status
          - Quality_Control_Defect_Rate_% → 同时保留原始值 + 生成 production_quality
          - 其余字段直接重命名
        """
        # 1. 重命名标准字段
        for real_name, canonical_name in self.COLUMN_MAPPING.items():
            if real_name in df.columns:
                df = df.withColumnRenamed(real_name, canonical_name)

        # 2. Machine_ID（Int/Double）转为设备编号格式 "M001"
        if "machine_id_raw" in df.columns:
            df = df.withColumn(
                "device_id",
                concat(lit("M"), lpad(col("machine_id_raw").cast("int").cast("string"), 3, "0"))
            )

        # 3. 从 defect_rate 反向推导 production_quality
        #    缺陷率越高 → 质量越低：quality = 100 - defect_rate * 10
        if "defect_rate" in df.columns:
            df = df.withColumn(
                "production_quality",
                spark_round(100.0 - col("defect_rate") * 10.0, 2)
            )

        # 4. 从 production_speed 推导 production_count（按小时折算）
        if "production_speed" in df.columns:
            df = df.withColumn(
                "production_count",
                spark_round(col("production_speed") / 60.0, 0).cast("int")
            )

        # 5. 添加 derived 字段：production_line 从 device_id 映射
        #    每 5 台设备划入一条产线（用 floor 确保整数除法）
        if "device_id" in df.columns and "production_line" not in df.columns:
            from pyspark.sql.functions import floor
            df = df.withColumn(
                "production_line",
                concat(lit("L"),
                       lpad((floor((col("machine_id_raw").cast("int") - 1) / 5) + 1).cast("string"), 2, "0"))
            )

        # 6. 添加 device_type 从 device_id 映射
        if "device_id" in df.columns and "device_type" not in df.columns:
            df = df.withColumn(
                "device_type",
                when(col("machine_id_raw") <= 10, lit("CNC_Machine"))
                .when(col("machine_id_raw") <= 20, lit("Robot_Arm"))
                .when(col("machine_id_raw") <= 30, lit("Conveyor_Belt"))
                .when(col("machine_id_raw") <= 40, lit("Press_Machine"))
                .otherwise(lit("Welding_Robot"))
            )

        # 7. 运营模式标准化（Active/RUNNING 统一为 RUNNING）
        if "status" in df.columns:
            df = df.withColumn(
                "status",
                when(col("status") == "Active", lit("RUNNING"))
                .when(col("status") == "Idle", lit("IDLE"))
                .when(col("status") == "Maintenance", lit("MAINTENANCE"))
                .otherwise(col("status"))
            )

        # 8. 异常标记：is_anomaly
        if all(c in df.columns for c in ["temperature", "vibration", "defect_rate", "error_rate"]):
            df = df.withColumn(
                "is_anomaly",
                when(
                    (col("temperature") > 80.0) |
                    (col("vibration") > 4.0) |
                    (col("defect_rate") > 8.0) |
                    (col("error_rate") > 12.0),
                    lit(1)
                ).otherwise(lit(0))
            )

        return df

    def read_csv(self, path: str, schema: StructType = None) -> DataFrame:
        """
        读取 CSV 文件并映射为规范字段名

        Args:
            path: CSV 文件路径
            schema: 预定义 Schema（可选）

        Returns:
            规范化的 DataFrame
        """
        reader = self.spark.read.csv(
            path,
            header=True,
            inferSchema=(schema is None),
            multiLine=True,
            escape='"'
        )

        if schema:
            reader = reader.schema(schema)

        df = reader

        logger.info(f"读取 CSV 完成: {path}, 原始列名: {df.columns}")

        # 映射为规范字段名
        df = self.map_columns_to_canonical(df)
        logger.info(f"字段映射后: {df.columns}")

        return df

    def standardize_timestamp(self, df: DataFrame,
                              timestamp_col: str = "timestamp",
                              output_col: str = "timestamp") -> DataFrame:
        """标准化时间戳格式"""
        df = df.withColumn(
            output_col,
            to_timestamp(col(timestamp_col), "yyyy-MM-dd HH:mm:ss")
        )
        df = df.withColumn(
            output_col,
            when(
                col(output_col).isNull(),
                to_timestamp(col(timestamp_col), "yyyy/MM/dd HH:mm:ss")
            ).otherwise(col(output_col))
        )
        df = df.withColumn(
            output_col,
            when(
                col(output_col).isNull(),
                to_timestamp(col(timestamp_col), "MM/dd/yyyy HH:mm:ss")
            ).otherwise(col(output_col))
        )
        return df

    def add_time_features(self, df: DataFrame,
                          timestamp_col: str = "timestamp") -> DataFrame:
        """添加时间派生特征"""
        return df.withColumn("date", date_format(col(timestamp_col), "yyyy-MM-dd")) \
                 .withColumn("hour_of_day", hour(col(timestamp_col))) \
                 .withColumn("day_of_week", dayofweek(col(timestamp_col))) \
                 .withColumn("year_month", date_format(col(timestamp_col), "yyyy-MM"))

    def remove_outliers(self, df: DataFrame,
                        threshold_std: float = 3.0) -> DataFrame:
        """基于标准差去除异常值"""
        numeric_cols = [
            "temperature", "vibration", "energy_consumption",
            "network_latency", "packet_loss", "defect_rate", "error_rate"
        ]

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

            lower = mean_val - threshold_std * std_val
            upper = mean_val + threshold_std * std_val
            df = df.filter((col(c) >= lower) & (col(c) <= upper))
            logger.info(f"  {c}: 3σ 过滤范围 [{lower:.2f}, {upper:.2f}]")

        return df

    def remove_physical_outliers(self, df: DataFrame) -> DataFrame:
        """基于物理合理范围过滤异常值"""
        for col_name, (low, high) in self.SENSOR_RANGES.items():
            if col_name in df.columns:
                df = df.filter(
                    col(col_name).isNull() |
                    ((col(col_name) >= low) & (col(col_name) <= high))
                )
                logger.info(f"  {col_name}: 物理范围 [{low}, {high}]")
        return df

    def filter_valid_status(self, df: DataFrame,
                            status_col: str = "status") -> DataFrame:
        """过滤有效的设备状态"""
        return df.filter(col(status_col).isin(self.VALID_STATUSES))

    def fill_missing_values(self, df: DataFrame) -> DataFrame:
        """填充缺失值"""
        numeric_cols = [
            "temperature", "vibration", "energy_consumption",
            "network_latency", "packet_loss", "defect_rate",
            "production_speed", "error_rate", "maintenance_score"
        ]

        for c in numeric_cols:
            if c not in df.columns:
                continue
            mean_val = df.select(avg(col(c))).collect()[0][0]
            if mean_val is not None:
                df = df.withColumn(
                    c,
                    when(col(c).isNull() | isnan(col(c)), lit(mean_val))
                    .otherwise(col(c))
                )
                logger.info(f"  {c}: 缺失值填充为均值 {mean_val:.2f}")

        if "status" in df.columns:
            df = df.withColumn(
                "status",
                when(col("status").isNull(), lit("UNKNOWN")).otherwise(col("status"))
            )

        return df

    def remove_duplicates(self, df: DataFrame,
                          subset: list = None) -> DataFrame:
        """去除重复记录"""
        if subset is None:
            subset = ["timestamp", "device_id"]
        return df.dropDuplicates(subset)

    def clean(self, df: DataFrame, use_3sigma: bool = True) -> DataFrame:
        """
        执行完整的数据清洗流程

        Args:
            df: 原始 DataFrame（已映射为规范字段名）
            use_3sigma: 是否使用 3σ 过滤

        Returns:
            清洗后的 DataFrame
        """
        initial_count = df.count()
        logger.info(f"开始数据清洗，初始记录数: {initial_count}")

        # Step 1: 去重
        df = self.remove_duplicates(df)
        logger.info(f"Step 1 去重后: {df.count()}")

        # Step 2: 标准化时间戳
        df = self.standardize_timestamp(df)

        # Step 3: 过滤无效时间戳
        df = df.filter(col("timestamp").isNotNull())
        logger.info(f"Step 3 过滤无效时间戳后: {df.count()}")

        # Step 4: 过滤设备状态
        df = self.filter_valid_status(df)
        logger.info(f"Step 4 过滤有效状态后: {df.count()}")

        # Step 5: 填充缺失值
        df = self.fill_missing_values(df)
        logger.info(f"Step 5 填充缺失值后: {df.count()}")

        # Step 6: 物理范围过滤
        df = self.remove_physical_outliers(df)
        logger.info(f"Step 6 物理范围过滤后: {df.count()}")

        # Step 7: 3σ 统计过滤（可选）
        if use_3sigma:
            df = self.remove_outliers(df)
            logger.info(f"Step 7 3σ 过滤后: {df.count()}")

        # Step 8: 添加时间特征
        df = self.add_time_features(df)

        final_count = df.count()
        removed = initial_count - final_count
        logger.info(f"数据清洗完成: {initial_count} → {final_count} "
                    f"(移除 {removed} 条, {removed / initial_count * 100:.1f}%)")

        return df

    def profile_data_quality(self, df: DataFrame):
        """生成数据质量报告"""
        total = df.count()
        stats = []
        for c in df.columns:
            dtype = df.schema[c].dataType.simpleString()
            non_null = df.filter(col(c).isNotNull()).count()
            null_count = total - non_null
            null_pct = round(null_count / total * 100, 2) if total > 0 else 0
            stats.append({
                "column": c, "type": dtype,
                "total": total, "non_null": non_null,
                "null_count": null_count, "null_pct": null_pct
            })
        return self.spark.createDataFrame(stats)


def main():
    """主入口：从 CSV 读取并清洗数据"""
    from config.spark_config import create_spark_session

    spark = create_spark_session(app_name="IoT-Data-Cleaner")

    cleaner = IoTDataCleaner(spark)

    import sys
    input_path = sys.argv[1] if len(sys.argv) > 1 else "../data/manufacturing_6G_dataset.csv"
    output_path = sys.argv[2] if len(sys.argv) > 2 else "../data/clean_iot_data.parquet"

    df = cleaner.read_csv(input_path)

    # 数据质量报告
    quality_df = cleaner.profile_data_quality(df)
    print("=== 原始数据质量报告 ===")
    quality_df.show(truncate=False, vertical=True)

    # 执行清洗
    clean_df = cleaner.clean(df)

    # 输出清洗后统计
    print(f"\n=== 清洗完成 ===")
    print(f"输出路径: {output_path}")
    print(f"最终记录数: {clean_df.count()}")
    print(f"字段列表: {clean_df.columns}")

    # 保存为 Parquet
    clean_df.write.mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(output_path)
    print(f"数据已保存至 {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
