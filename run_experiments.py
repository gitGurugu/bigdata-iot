#!/usr/bin/env python3
"""
完整实验运行脚本 — 在 spark-submit 容器中执行

执行内容：
1. 从 HDFS 读取数据 → 清洗 → 保存 Parquet 到 HDFS
2. 运行 5 个分析模块
3. 运行 6 个性能调优实验
4. 保存实验结果 CSV
"""

import sys, os, time, json

sys.path.insert(0, '/opt/spark')
sys.path.insert(0, '/opt/spark/python')

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, sum as spark_sum, when, lit

HDFS_BASE = "hdfs://namenode:9000/user/iot"
CSV_PATH = f"{HDFS_BASE}/raw_data/manufacturing_6G_dataset.csv"
CLEAN_PARQUET = f"{HDFS_BASE}/clean_data/clean_iot_data.parquet"
CSV_COPY = "/opt/spark/data/manufacturing_6G_dataset.csv"
CLEAN_LOCAL = "/tmp/clean_iot_data.parquet"
RESULTS_DIR = "/tmp/results"

os.makedirs(RESULTS_DIR, exist_ok=True)
os.makedirs("/tmp/charts", exist_ok=True)


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}")


def section(title):
    print(f"\n{'='*60}")
    print(f"  {title}")
    print(f"{'='*60}")


# ============ 初始化 Spark ============
section("初始化 Spark")
spark = SparkSession.builder \
    .appName("IoT-Complete-Experiment") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "10") \
    .config("spark.sql.adaptive.enabled", "false") \
    .getOrCreate()

log(f"Spark {spark.version} 已启动")

# ============ 1. 数据读取与清洗 ============
section("Step 1: 数据读取与清洗")

from preprocessing.data_cleaner import IoTDataCleaner
cleaner = IoTDataCleaner(spark)

# 尝试 HDFS 路径，失败则用本地
try:
    log(f"从 HDFS 读取: {CSV_PATH}")
    df = cleaner.read_csv(CSV_PATH)
except Exception as e:
    log(f"HDFS 读取失败 ({e})，改用本地路径")
    df = cleaner.read_csv(CSV_COPY)

log(f"原始数据: {df.count()} 行")
clean_df = cleaner.clean(df, use_3sigma=False)
log(f"清洗后: {clean_df.count()} 行")

# 保存到本地供后续使用
clean_df.write.mode("overwrite").option("compression", "snappy").parquet(CLEAN_LOCAL)
log(f"清洗数据已保存: {CLEAN_LOCAL}")

# ============ 2. 分析模块 ============
section("Step 2: Spark SQL 分析模块")

all_results = {}

# --- 模块 1 ---
log("模块1: 设备运行状态概览")
from analysis.module1_device_overview import DeviceOverviewAnalyzer
m1 = DeviceOverviewAnalyzer(spark)
m1_df = m1.device_avg_metrics(clean_df)
log(f"  设备数: {m1_df.count()}")
m1_df.show(5, truncate=False)
m1_df.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{RESULTS_DIR}/module1_device_metrics")
all_results["module1"] = {"devices": m1_df.count()}

# --- 模块 2 ---
log("模块2: 时序趋势分析")
from analysis.module2_time_series_trend import TimeSeriesTrendAnalyzer
m2 = TimeSeriesTrendAnalyzer(spark)
m2_hourly = m2.hourly_trend(clean_df)
log(f"  小时数: {m2_hourly.count()}")
m2_hourly.show(5, truncate=False)
m2_hourly.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{RESULTS_DIR}/module2_hourly_trend")
all_results["module2"] = {"hours": m2_hourly.count()}

# --- 模块 3 ---
log("模块3: 异常工况筛选")
from analysis.module3_anomaly_detection import AnomalyDetector
m3 = AnomalyDetector(spark)
anomaly_df = m3.static_threshold_anomaly(clean_df)
anomaly_count = anomaly_df.count()
log(f"  异常记录: {anomaly_count} ({anomaly_count/100000*100:.1f}%)")
m3.device_anomaly_summary(anomaly_df).show(5, truncate=False)
m3.anomaly_by_reason(anomaly_df).show(truncate=False)
anomaly_df.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{RESULTS_DIR}/module3_anomalies")
all_results["module3"] = {"anomaly_count": anomaly_count, "ratio": round(anomaly_count/100000*100, 2)}

# --- 模块 4 ---
log("模块4: 设备健康评分")
from analysis.module4_health_score import HealthScoreAnalyzer
m4 = HealthScoreAnalyzer(spark)
health_df = m4.calculate_health_scores(clean_df)
m4_health_dist = m4.health_level_distribution(health_df)
log(f"  健康等级分布:")
m4_health_dist.show(truncate=False)
m4_health_dist.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{RESULTS_DIR}/module4_health_dist")
all_results["module4"] = {row["health_level"]: int(row["count"]) for row in m4_health_dist.collect()}

# --- 模块 5 ---
log("模块5: 产线效率分析")
from analysis.module5_production_efficiency import ProductionEfficiencyAnalyzer
m5 = ProductionEfficiencyAnalyzer(spark)
m5_line = m5.line_production_summary(clean_df)
m5_efficiency = m5.efficiency_ranking(clean_df)
log(f"  产线数: {m5_line.count()}")
m5_line.show(5, truncate=False)
m5_line.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{RESULTS_DIR}/module5_line_summary")
m5_efficiency.coalesce(1).write.mode("overwrite").option("header","true").csv(f"{RESULTS_DIR}/module5_efficiency")
all_results["module5"] = {"lines": m5_line.count()}

log("✅ 5 个分析模块全部完成")

# ============ 3. 性能调优实验 ============
section("Step 3: 性能调优实验")

perf_log = []

# --- 实验 1: CSV vs Parquet ---
log("实验1: CSV vs Parquet")
from performance_tuning.exp1_csv_vs_parquet import run_experiment as exp1_run
import pandas as pd
# 需要 CSV 和 Parquet 路径，用本地文件
csv_local = CSV_COPY
if os.path.exists(csv_local):
    exp1_result = exp1_run(csv_local, CLEAN_LOCAL, spark)
    perf_log.append(("CSV vs Parquet", exp1_result["comparison"]["speedup_factor"],
                     f"CSV: {exp1_result['csv']['duration_sec']}s → Parquet: {exp1_result['parquet']['duration_sec']}s"))
    log(f"  CSV: {exp1_result['csv']['duration_sec']}s, Parquet: {exp1_result['parquet']['duration_sec']}s, 加速: {exp1_result['comparison']['speedup_factor']}x")

# --- 实验 2: 日期分区 ---
log("实验2: 按日期分区")
from performance_tuning.exp2_partition_by_date import PartitionExperiment
exp2 = PartitionExperiment(spark)
exp2_result = exp2.run(clean_df, "/tmp/exp2")
sp = exp2_result["single_day"]
perf_log.append(("按日期分区", sp["speedup"], f"无分区: {sp['unpartitioned_sec']}s → 分区: {sp['partitioned_sec']}s"))
log(f"  单天: {sp['unpartitioned_sec']}s → {sp['partitioned_sec']}s, 加速: {sp['speedup']}x")

# --- 实验 3: 按设备分区 ---
log("实验3: 按设备 ID 分区")
from performance_tuning.exp3_partition_by_machine import MachinePartitionExperiment
exp3 = MachinePartitionExperiment(spark)
exp3_result = exp3.run(clean_df, "/tmp/exp3")
avg_sp = exp3_result.get("avg_speedup", 0)
perf_log.append(("按设备分区", avg_sp, f"平均加速: {avg_sp}x"))
log(f"  平均加速: {avg_sp}x")

# --- 实验 4: Cache ---
log("实验4: Cache 缓存优化")
from performance_tuning.exp4_cache_optimization import CacheExperiment
exp4 = CacheExperiment(spark)
exp4_result = exp4.run(clean_df)
comp4 = exp4_result["comparison"]
perf_log.append(("Cache 缓存", comp4["speedup_factor"],
                 f"无缓存: {exp4_result['no_cache']['total_duration_sec']}s → 有缓存: {exp4_result['with_cache']['total_duration_sec']}s"))
log(f"  无缓存: {exp4_result['no_cache']['total_duration_sec']}s → 有缓存: {exp4_result['with_cache']['total_duration_sec']}s, 加速: {comp4['speedup_factor']}x")

# --- 实验 5: AQE ---
log("实验5: AQE 自适应执行")
from performance_tuning.exp5_aqe_optimization import AQEExperiment
exp5 = AQEExperiment()
exp5_result = exp5.run(spark, clean_df)
comp5 = exp5_result["comparison"]
ao = exp5_result["aqe_off"]["total_sec"]
aon = exp5_result["aqe_on"]["total_sec"]
perf_log.append(("AQE 自适应", comp5["total_speedup"], f"关闭: {ao}s → 开启: {aon}s"))
log(f"  AQE 关闭: {ao}s → 开启: {aon}s, 加速: {comp5['total_speedup']}x")

# --- 实验 6: Broadcast Join ---
log("实验6: Broadcast Join")
from performance_tuning.exp6_broadcast_join import BroadcastJoinExperiment
exp6 = BroadcastJoinExperiment(spark)
exp6_result = exp6.run(clean_df)
comp6 = exp6_result["comparison"]
smj = exp6_result["sort_merge_join"]["duration_sec"]
bhj = exp6_result["broadcast_hash_join"]["duration_sec"]
perf_log.append(("Broadcast Join", comp6["speedup_factor"], f"SMJ: {smj}s → BHJ: {bhj}s"))
log(f"  Sort Merge: {smj}s → Broadcast: {bhj}s, 加速: {comp6['speedup_factor']}x")

log("✅ 6 个性能实验全部完成")

# ============ 4. 汇总结果 ============
section("Step 4: 生成结果汇总")

import json

summary = {
    "analysis": all_results,
    "performance": [
        {"experiment": name, "speedup": round(sp, 2), "detail": detail}
        for name, sp, detail in perf_log
    ],
}

summary_path = f"{RESULTS_DIR}/experiment_summary.json"
with open(summary_path, "w") as f:
    json.dump(summary, f, indent=2, ensure_ascii=False)

print(f"\n结果汇总已保存: {summary_path}")
print(f"\n{'='*60}")
print(f"  🏆 全部实验完成！性能实验结果：")
print(f"{'='*60}")
print(f"  {'实验名称':<20s} {'加速比':<10s} {'详情'}")
print(f"  {'-'*60}")
for name, sp, detail in perf_log:
    print(f"  {name:<20s} {sp:<8.2f}x {detail}")
print(f"{'='*60}")

spark.stop()
print("\nSpark 已关闭。所有实验完成！")
