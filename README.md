# 基于 PySpark 的工业 IoT 传感器时序数据分析与性能调优研究

## 项目简介

本项目基于 Kaggle **Intelligent Manufacturing Dataset**（智能制造数据集），使用 PySpark 对工业 IoT 传感器时序数据进行清洗、聚合、窗口统计和异常筛选，并通过 Parquet、分区、Cache、AQE 等 Spark 优化手段提升查询性能。最终结果存储到 MongoDB / HBase，并通过可视化展示。

## 系统架构

```
Kaggle 工业 IoT 数据集
        ↓
数据预处理（字段规范化 / 缺失值处理 / 时间格式转换 / 异常值过滤）
        ↓
HDFS 分布式存储（raw_data / clean_data / parquet_data）
        ↓
PySpark 分布式计算（清洗、聚合、Join、窗口统计）
        ↓
Spark SQL 查询分析（设备状态 / 传感器趋势 / 异常工况 / 产线效率）
        ↓
性能调优实验（CSV vs Parquet / 分区 / Cache / AQE / Broadcast Join）
        ↓
MongoDB / HBase（设备健康指标、异常统计、查询结果）
        ↓
可视化展示（趋势图 / Top-N 图 / 性能优化对比图 / 异常工况表）
```

## 项目结构

```
bigdata-iot-project/
├── README.md                   # 项目说明
├── requirements.txt            # Python 依赖
├── docker-compose.yml          # Docker 环境配置
├── Dockerfile                  # 自定义镜像
├── main.py                     # 主入口
├── config/
│   └── spark_config.py         # Spark 配置
├── data/
│   └── sample_data_generator.py # 模拟数据生成器（脱机运行时使用）
│   └── scale_dataset.py          # 数据扩容脚本（Spark 规模测试）
├── preprocessing/
│   ├── data_cleaner.py         # 数据清洗
│   └── data_converter.py       # 格式转换（CSV→Parquet）
├── analysis/
│   ├── module1_device_overview.py      # 设备运行状态概览
│   ├── module2_time_series_trend.py    # 时序趋势分析
│   ├── module3_anomaly_detection.py    # 异常工况筛选
│   ├── module4_health_score.py         # 设备健康评分
│   └── module5_production_efficiency.py # 产线效率分析
├── performance_tuning/
│   ├── exp1_csv_vs_parquet.py          # CSV vs Parquet
│   ├── exp2_partition_by_date.py       # 按日期分区
│   ├── exp3_partition_by_machine.py    # 按设备分区
│   ├── exp4_cache_optimization.py      # Cache 优化
│   ├── exp5_aqe_optimization.py        # AQE 优化
│   └── exp6_broadcast_join.py          # Broadcast Join 优化
├── visualization/
│   ├── generate_charts.py     # 可视化图表生成
│   └── report_visualizer.py   # 综合报告可视化
├── storage/
│   ├── mongodb_sink.py        # MongoDB 存储
│   └── hbase_sink.py          # HBase 存储
├── llm_assist/
│   └── report_generator.py    # LLM 辅助报告生成
└── docs/
    └── 实验报告.md             # 完整课程实验报告
```

## 环境要求

- Docker Desktop
- Docker Compose
- Python 3.8+（仅本地脱离 Docker 运行时需要）
- Apache Spark / HDFS / MongoDB / HBase 已在 `docker-compose.yml` 中配置

## 快速开始

推荐使用 Docker 运行实验。当前 `docker-compose.yml` 已配置为自动执行完整实验：`spark-submit` 容器启动后会等待 `data/manufacturing_6G_dataset.csv` 存在，然后通过 `/opt/spark/bin/spark-submit` 执行 `main.py --step all`。

### 1. 进入项目目录

```bash
cd bigdata-iot-project
```

### 2. 启动 Docker 实验环境

首次启动或修改 Dockerfile 后建议加 `--build`：

```bash
docker compose up -d --build
```

如果使用旧版 Docker Compose，也可以执行：

```bash
docker-compose up -d --build
```

启动后 `spark-submit` 会自动运行完整实验。查看实时日志：

```bash
docker compose logs -f spark-submit
```

### 3. 检查容器状态

```bash
docker compose ps
```

正常情况下应看到以下容器处于 `Up` 状态：

- `spark-master`
- `spark-worker-1`
- `spark-worker-2`
- `spark-submit`
- `namenode`
- `datanode`
- `mongodb`
- `hbase`

其中 `namenode` 和 `datanode` 最好显示 `healthy`。

### 4. 确认输入数据

实验默认使用：

```bash
data/manufacturing_6G_dataset.csv
```

如果没有该文件，可先用数据生成脚本生成样例数据：

```bash
docker compose run --rm --entrypoint python3 spark-submit /opt/spark/data/sample_data_generator.py --days 7 --devices 10 --output /opt/spark/data/manufacturing_6G_dataset.csv
```

如果首次启动前没有输入 CSV，`spark-submit` 会停在等待状态。生成或放入 CSV 后，实验会继续执行。

### 5. 可选：扩容数据集

原始 `manufacturing_6G_dataset.csv` 约 10 万行，适合验证流程，但数据量偏小，不足以充分体现 Spark 的分布式计算优势。可以基于原始字段结构扩展到 100 万或 500 万行：

```bash
docker compose run --rm --entrypoint python3 spark-submit /opt/spark/data/scale_dataset.py \
  --input /opt/spark/data/manufacturing_6G_dataset.csv \
  --output /opt/spark/data/manufacturing_6G_dataset_1m.csv \
  --rows 1000000 \
  --overwrite
```

扩容脚本会保留原始字段结构，按周期平移时间戳，并对温度、振动、能耗、网络延迟等数值字段做小幅扰动。扩容数据用于 Spark 规模测试，不代表新的真实采集数据。

### 5. 手动重新运行完整实验

自动执行失败或需要重新跑时，可以重新创建一次 `spark-submit` 任务容器。PySpark 程序要通过 `/opt/spark/bin/spark-submit` 启动，不要直接用 `python3` 跑 `main.py`：

```bash
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-submit /opt/spark/main.py --step all --input data/manufacturing_6G_dataset.csv
```

使用 100 万行扩容数据时，将输入文件改为：

```bash
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-submit /opt/spark/main.py --step all --input data/manufacturing_6G_dataset_1m.csv
```

完整流程包括：

1. 数据清洗与 Parquet 转换
2. 五个 Spark SQL 分析模块
3. 性能调优实验
4. 图表和 HTML 报告生成

## 分步骤运行

如果完整流程失败或只想执行某一阶段，可以分步骤运行。

### 数据清洗

```bash
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-submit /opt/spark/main.py --step clean --input data/manufacturing_6G_dataset.csv
```

成功后应生成：

```bash
data/clean_iot_data.parquet/
data/clean_iot_data.csv/
```

### 分析模块

```bash
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-submit /opt/spark/main.py --step analyze --input data/clean_iot_data.parquet
```

成功后应生成：

```bash
data/analysis_results/
data/analysis_results/analysis_summary.json
```

### 性能调优实验

```bash
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-submit /opt/spark/main.py --step tune --input data/clean_iot_data.parquet --csv-input data/manufacturing_6G_dataset.csv
```

成功后应生成：

```bash
data/performance_results/
data/performance_results/all_results.json
```

### 可视化报告

```bash
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-submit /opt/spark/main.py --step visualize
```

成功后应生成：

```bash
charts/
report/report.html
report/summary.md
```

## 输出结果检查

执行完成后，可以用下面的命令检查输出是否真的生成：

```bash
docker compose run --rm --entrypoint find spark-submit /opt/spark/data -maxdepth 3 -type f
docker compose run --rm --entrypoint find spark-submit /opt/spark/charts -maxdepth 2 -type f
docker compose run --rm --entrypoint find spark-submit /opt/spark/report -maxdepth 2 -type f
```

重点检查：

- `data/clean_iot_data.parquet/` 下是否有 `part-*.parquet`
- `data/clean_iot_data.csv/` 下是否有 `part-*.csv`
- `data/analysis_results/analysis_summary.json` 是否存在
- `data/performance_results/all_results.json` 是否存在
- `charts/*.png` 是否存在
- `report/report.html` 是否存在

如果 `clean_iot_data.parquet` 只是一个空目录，说明清洗输出没有成功。

## 运行状态和日志

查看当前是否还有任务在运行：

```bash
docker compose ps spark-submit
```

如果 `spark-submit` 是 `Up`，说明自动实验还在运行或正在等待输入文件。如果 `spark-submit` 已经退出，先查看日志确认成功或失败原因：

```bash
docker compose logs --tail 200 spark-submit
```

查看 Spark Master 日志：

```bash
docker logs --tail 100 spark-master
```

查看 Worker 日志：

```bash
docker logs --tail 100 spark-worker-1
docker logs --tail 100 spark-worker-2
```

查看容器整体状态：

```bash
docker ps -a
```

## 常见问题

### `spark-submit` 没有输出

先查看日志：

```bash
docker compose logs -f spark-submit
```

如果日志停在等待输入文件，说明缺少：

```bash
data/manufacturing_6G_dataset.csv
```

生成样例数据或把真实数据放到 `data/` 目录后，实验会继续执行。

### `spark-submit` 容器退出

这是正常的任务型运行方式。完整实验执行完后，`spark-submit` 会退出，输出保留在挂载目录：

```bash
data/
charts/
report/
```

### 直接执行 `python` 或 `python3` 报 `No module named 'pyspark'`

PySpark 位于 Spark 镜像的 `/opt/spark/python/lib/` 目录，直接使用系统 `python3` 不会自动加载这些路径。请使用 Spark 提交入口：

```bash
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-submit /opt/spark/main.py --help
```

### `run_experiments.py` 在容器内找不到

当前 `docker-compose.yml` 已把 `run_experiments.py` 挂载到容器内：

```bash
/opt/spark/run_experiments.py
```

正式实验入口仍以 `main.py` 为准。

### Spark Web UI

启动后可以访问：

- Spark Master UI: <http://localhost:8080>
- Worker 1 UI: <http://localhost:8081>
- Worker 2 UI: <http://localhost:8082>
- HDFS NameNode UI: <http://localhost:9870>

### 关于 Spark 运行模式

当前 `main.py` 中 SparkSession 默认使用 `local[*]`。因此实验主要在 `spark-submit` 容器内执行，Docker 中的 Spark Master/Worker 用于环境展示和集群组件验证。如需强制提交到 Standalone 集群，需要在代码中把 master 配置为 `spark://spark-master:7077`。

## 分析模块

| 模块 | 功能 | 对应 SQL 查询 |
|------|------|---------------|
| 设备状态概览 | 每台设备的平均温度、振动、能耗 | GROUP BY + AVG |
| 时序趋势分析 | 温度/振动/能耗随时间变化 | 时间分桶 + 窗口函数 |
| 异常工况筛选 | 基于规则检测异常 | WHERE + 阈值条件 |
| 设备健康评分 | 多维度综合评分 | CASE WHEN + 聚合 |
| 产线效率分析 | 产线生产指标对比 | JOIN + 分组统计 |

## 性能调优实验

| 实验 | 对比项 | 优化手段 |
|------|--------|----------|
| 实验一 | CSV vs Parquet | 列式存储 |
| 实验二 | 无分区 vs 日期分区 | 分区裁剪 |
| 实验三 | 按设备 ID 分区 | 设备级分区 |
| 实验四 | Cache 优化 | 中间结果复用 |
| 实验五 | AQE 优化 | 自适应执行 |
| 实验六 | Broadcast Join | 小表广播 |

## 可视化输出

- 温度 / 振动随时间变化折线图
- 不同设备异常次数 Top-N 柱状图
- 不同产线平均能耗对比柱状图
- 设备健康等级分布饼图
- Spark 查询性能优化对比柱状图
