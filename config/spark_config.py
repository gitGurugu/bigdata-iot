"""
Spark 配置模块

提供统一的 SparkSession 初始化配置，支持：
- 基础 Spark 配置
- AQE 自适应执行开关
- Parquet 相关配置
- Shuffle 分区配置
- 序列化配置
"""

from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "Industrial-IoT-Analysis",
    enable_aqe: bool = True,
    enable_coalesce: bool = True,
    shuffle_partitions: int = 200,
    master_url: str = "local[*]",
) -> SparkSession:
    """
    创建并配置 SparkSession

    Args:
        app_name: 应用名称
        enable_aqe: 是否开启 AQE
        enable_coalesce: 是否开启分区合并
        shuffle_partitions: Shuffle 默认分区数
        master_url: Spark Master URL

    Returns:
        SparkSession
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master_url)
        # Parquet 配置
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.parquet.mergeSchema", "false")
        .config("spark.sql.parquet.filterPushdown", "true")
        # Shuffle 配置
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        # 序列化配置
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        # 动态分配
        .config("spark.dynamicAllocation.enabled", "true")
        .config("spark.dynamicAllocation.minExecutors", "1")
        .config("spark.dynamicAllocation.maxExecutors", "4")
        # 内存配置
        .config("spark.sql.adaptive.enabled", str(enable_aqe).lower())
    )

    if enable_aqe:
        builder = (
            builder
            .config("spark.sql.adaptive.coalescePartitions.enabled", str(enable_coalesce).lower())
            .config("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false")
            .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "10")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
            .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
        )

    return builder.getOrCreate()


def get_base_config() -> dict:
    """
    获取基础配置字典（用于展示和实验对比）

    Returns:
        配置字典
    """
    return {
        "spark.sql.parquet.compression.codec": "snappy",
        "spark.sql.parquet.filterPushdown": "true",
        "spark.sql.shuffle.partitions": 200,
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.dynamicAllocation.enabled": "true",
    }


def get_aqe_config() -> dict:
    """
    获取 AQE 相关配置字典

    Returns:
        AQE 配置字典
    """
    return {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.parallelismFirst": "false",
        "spark.sql.adaptive.coalescePartitions.minPartitionNum": "10",
        "spark.sql.adaptive.skewJoin.enabled": "true",
    }


def get_hdfs_base_path() -> str:
    """获取 HDFS 基础路径"""
    return "hdfs://namenode:9000/user/iot"


def get_hdfs_paths() -> dict:
    """
    获取 HDFS 存储路径

    Returns:
        路径字典
    """
    base = get_hdfs_base_path()
    return {
        "raw_csv": f"{base}/raw_data/csv",
        "raw_parquet": f"{base}/raw_data/parquet",
        "clean_parquet": f"{base}/clean_data",
        "clean_partitioned_date": f"{base}/clean_data/partitioned_by_date",
        "clean_partitioned_machine": f"{base}/clean_data/partitioned_by_machine",
        "metrics_output": f"{base}/analysis_output/metrics",
        "anomaly_output": f"{base}/analysis_output/anomaly",
        "health_output": f"{base}/analysis_output/health",
        "efficiency_output": f"{base}/analysis_output/efficiency",
        "performance_results": f"{base}/performance_results",
    }
