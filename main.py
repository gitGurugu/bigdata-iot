#!/usr/bin/env python3
"""
主入口：工业 IoT 传感器时序数据分析与性能调优

完整数据处理、分析、性能调优、可视化和存储流水线。

使用方法：
    # 1. 生成模拟数据
    python data/sample_data_generator.py --days 7 --devices 10 --output data/iot_sensor_data.csv

    # 2. 数据清洗与格式转换
    python main.py --step clean --input data/iot_sensor_data.csv

    # 3. 运行分析模块
    python main.py --step analyze --input data/clean_iot_data.parquet

    # 4. 性能调优实验
    python main.py --step tune --input data/clean_iot_data.parquet

    # 5. 可视化
    python main.py --step visualize

    # 6. 全部执行
    python main.py --step all --input data/iot_sensor_data.csv
"""

import os
import sys
import time
import json
import argparse
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("main")


def step_data_clean(args):
    """数据清洗与格式转换"""
    print("\n" + "=" * 60)
    print("🛠️ 步骤1: 数据清洗与格式转换")
    print("=" * 60)

    from config.spark_config import create_spark_session
    from preprocessing.data_cleaner import IoTDataCleaner
    from preprocessing.data_converter import DataConverter

    spark = create_spark_session(app_name="IoT-Main-Clean")

    input_path = args.input or "data/manufacturing_6G_dataset.csv"
    clean_path = args.clean_output or "data/clean_iot_data.parquet"

    # 读取 CSV
    print(f"\n▶ 读取数据: {input_path}")
    cleaner = IoTDataCleaner(spark)
    raw_df = cleaner.read_csv(input_path)

    # 质量报告
    print("\n▶ 数据质量报告:")
    quality_df = cleaner.profile_data_quality(raw_df)
    quality_df.show(truncate=False)

    # 清洗
    print("\n▶ 执行数据清洗...")
    clean_df = cleaner.clean(raw_df, use_3sigma=True)

    # 转换：CSV → Parquet
    print(f"\n▶ 保存清洗后 Parquet: {clean_path}")
    clean_df.write.mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(clean_path)

    # 同时保存 CSV 格式用于实验一对比
    csv_output = clean_path.replace(".parquet", ".csv")
    clean_df.coalesce(1).write.mode("overwrite") \
        .option("header", "true") \
        .csv(csv_output)

    row_count = clean_df.count()
    print(f"\n✅ 清洗完成: {row_count:,} 条记录")
    print(f"  Parquet: {clean_path}")
    print(f"  CSV: {csv_output}")

    spark.stop()
    return clean_path


def step_analyze(args):
    """执行分析模块"""
    print("\n" + "=" * 60)
    print("📊 步骤2: Spark SQL 分析模块")
    print("=" * 60)

    from config.spark_config import create_spark_session

    input_path = args.input or "data/clean_iot_data.parquet"
    output_base = args.analysis_output or "data/analysis_results"

    spark = create_spark_session(app_name="IoT-Main-Analyze")
    df = spark.read.parquet(input_path)

    print(f"\n▶ 加载数据: {input_path}")
    print(f"  记录数: {df.count():,}")
    print(f"  字段: {df.columns}")

    results = {}

    # 模块1: 设备状态概览
    print("\n" + "-" * 40)
    from analysis.module1_device_overview import DeviceOverviewAnalyzer
    m1 = DeviceOverviewAnalyzer(spark)
    results["module1"] = m1.full_overview_report(
        df, f"{output_base}/module1"
    )

    # 模块2: 时序趋势
    print("\n" + "-" * 40)
    from analysis.module2_time_series_trend import TimeSeriesTrendAnalyzer
    m2 = TimeSeriesTrendAnalyzer(spark)
    results["module2"] = m2.full_trend_report(
        df, f"{output_base}/module2"
    )

    # 模块3: 异常检测
    print("\n" + "-" * 40)
    from analysis.module3_anomaly_detection import AnomalyDetector
    m3 = AnomalyDetector(spark)
    results["module3"] = m3.full_anomaly_report(
        df, f"{output_base}/module3", use_dynamic=False
    )

    # 模块4: 健康评分
    print("\n" + "-" * 40)
    from analysis.module4_health_score import HealthScoreAnalyzer
    m4 = HealthScoreAnalyzer(spark)
    results["module4"] = m4.full_health_report(
        df, f"{output_base}/module4"
    )

    # 模块5: 生产效率
    print("\n" + "-" * 40)
    from analysis.module5_production_efficiency import ProductionEfficiencyAnalyzer
    m5 = ProductionEfficiencyAnalyzer(spark)
    results["module5"] = m5.full_efficiency_report(
        df, f"{output_base}/module5"
    )

    # 保存分析摘要
    summary_path = f"{output_base}/analysis_summary.json"
    os.makedirs(output_base, exist_ok=True)
    with open(summary_path, "w") as f:
        json.dump(results, f, indent=2, default=str)

    print(f"\n✅ 分析完成，摘要保存至 {summary_path}")
    spark.stop()
    return results


def step_tune(args):
    """执行性能调优实验"""
    print("\n" + "=" * 60)
    print("⚡ 步骤3: Spark SQL 性能调优实验")
    print("=" * 60)

    from config.spark_config import create_spark_session

    input_path = args.input or "data/clean_iot_data.parquet"
    csv_path = args.csv_input or "data/iot_sensor_data.csv"
    output_base = args.tune_output or "data/performance_results"

    perf_results = {}

    # 实验1: CSV vs Parquet
    print("\n" + "=" * 40)
    from performance_tuning.exp1_csv_vs_parquet import run_experiment as exp1
    spark1 = create_spark_session(app_name="Exp1-CSV-vs-Parquet")
    perf_results["exp1"] = exp1(
        csv_path, input_path, spark1
    )
    spark1.stop()

    # 实验2: 日期分区
    print("\n" + "=" * 40)
    from performance_tuning.exp2_partition_by_date import PartitionExperiment
    spark2 = create_spark_session(app_name="Exp2-Partition-Date")
    df2 = spark2.read.parquet(input_path)
    exp2 = PartitionExperiment(spark2)
    perf_results["exp2"] = exp2.run(df2, f"{output_base}/exp2")
    spark2.stop()

    # 实验4: Cache
    print("\n" + "=" * 40)
    from performance_tuning.exp4_cache_optimization import CacheExperiment
    spark4 = create_spark_session(app_name="Exp4-Cache", shuffle_partitions=50)
    df4 = spark4.read.parquet(input_path)
    exp4 = CacheExperiment(spark4)
    perf_results["exp4"] = exp4.run(df4)
    spark4.stop()

    # 实验5: AQE
    print("\n" + "=" * 40)
    from performance_tuning.exp5_aqe_optimization import AQEExperiment
    spark5 = create_spark_session(app_name="Exp5-AQE", enable_aqe=False)
    df5 = spark5.read.parquet(input_path)
    exp5 = AQEExperiment()
    perf_results["exp5"] = exp5.run(spark5, df5)
    spark5.stop()

    # 实验6: Broadcast Join
    print("\n" + "=" * 40)
    from performance_tuning.exp6_broadcast_join import BroadcastJoinExperiment
    spark6 = create_spark_session(app_name="Exp6-Broadcast-Join", shuffle_partitions=100)
    df6 = spark6.read.parquet(input_path)
    exp6 = BroadcastJoinExperiment(spark6)
    perf_results["exp6"] = exp6.run(df6)
    spark6.stop()

    # 保存结果
    summary_path = f"{output_base}/all_results.json"
    os.makedirs(output_base, exist_ok=True)
    with open(summary_path, "w") as f:
        json.dump(perf_results, f, indent=2, default=str)

    print(f"\n✅ 性能调优实验完成，结果保存至 {summary_path}")
    return perf_results


def step_visualize(args):
    """生成可视化图表和报告"""
    print("\n" + "=" * 60)
    print("📈 步骤4: 可视化与报告生成")
    print("=" * 60)

    from visualization.generate_charts import ChartGenerator
    from visualization.report_visualizer import ReportVisualizer

    analysis_dir = args.analysis_output or "data/analysis_results"
    perf_json = args.tune_output or "data/performance_results/all_results.json"
    charts_dir = args.charts_output or "charts"
    report_dir = args.report_output or "report"

    # 生成图表
    generator = ChartGenerator(charts_dir)
    charts = generator.generate_all_charts(
        analysis_results_dir=analysis_dir,
        performance_json=perf_json if os.path.exists(perf_json) else None
    )

    # 生成 HTML 报告
    visualizer = ReportVisualizer(report_dir)
    html_path = visualizer.generate_html_report(charts)
    md_summary = visualizer.generate_markdown_summary()

    # 保存 Markdown 摘要
    md_path = os.path.join(report_dir, "summary.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(md_summary)

    print(f"\n✅ 可视化完成")
    print(f"  图表目录: {charts_dir}/")
    print(f"  HTML 报告: {html_path}")
    print(f"  Markdown 摘要: {md_path}")


def step_all(args):
    """全流程执行"""
    print("\n" + "🏆" * 20)
    print("🏆 全流程执行：工业 IoT 传感器数据分析与性能调优")
    print("🏆" * 20)

    start_time = time.time()
    raw_input_path = args.input

    # Step 1: 数据清洗
    clean_path = step_data_clean(args)

    # Step 2: 分析
    args.input = clean_path
    results = step_analyze(args)

    # Step 3: 性能调优
    if not args.csv_input:
        args.csv_input = raw_input_path or "data/manufacturing_6G_dataset.csv"
    perf = step_tune(args)

    # Step 4: 可视化
    step_visualize(args)

    total_time = time.time() - start_time
    print(f"\n{'=' * 60}")
    print(f"✅ 全流程完成! 总耗时: {total_time:.1f}s")
    print(f"{'=' * 60}")


def main():
    """命令行入口"""
    parser = argparse.ArgumentParser(
        description="工业 IoT 传感器数据分析与性能调优",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
    # 完整流程
    python main.py --step all --input data/iot_sensor_data.csv

    # 单步执行
    python main.py --step clean --input data/iot_sensor_data.csv
    python main.py --step analyze --input data/clean_iot_data.parquet
    python main.py --step tune --input data/clean_iot_data.parquet
    python main.py --step visualize
        """
    )

    parser.add_argument(
        "--step", type=str, default="all",
        choices=["all", "clean", "analyze", "tune", "visualize"],
        help="执行步骤"
    )
    parser.add_argument("--input", type=str, help="输入数据路径")
    parser.add_argument("--csv-input", type=str, help="CSV 输入路径（实验一）")
    parser.add_argument("--clean-output", type=str, default="data/clean_iot_data.parquet",
                        help="清洗后数据输出路径")
    parser.add_argument("--analysis-output", type=str, default="data/analysis_results",
                        help="分析结果输出目录")
    parser.add_argument("--tune-output", type=str, default="data/performance_results",
                        help="性能实验结果输出目录")
    parser.add_argument("--charts-output", type=str, default="charts",
                        help="图表输出目录")
    parser.add_argument("--report-output", type=str, default="report",
                        help="报告输出目录")

    args = parser.parse_args()

    steps = {
        "clean": step_data_clean,
        "analyze": step_analyze,
        "tune": step_tune,
        "visualize": step_visualize,
        "all": step_all,
    }

    steps[args.step](args)


if __name__ == "__main__":
    main()
