# 基于 PySpark 的工业 IoT 数据分析与性能调优 PPT 展示内容

> 建议制作 14 页 PPT。每页包含“页面内容”和“讲解提示”，可直接复制到 PowerPoint。

---

## 第 1 页：标题页

### 页面内容

**基于 PySpark 的工业 IoT 传感器时序数据分析与性能调优**

课程实验 / 大数据技术实践

姓名、班级、日期

### 讲解提示

本实验围绕智能制造场景下的工业 IoT 传感器数据，完成从环境搭建、数据清洗、Spark SQL 分析、性能调优到可视化展示的完整流程。

---

## 第 2 页：实验背景与目标

### 页面内容

- 工业 IoT 设备持续产生温度、振动、能耗、网络和生产质量数据
- 单机处理方式难以支撑大规模时序数据分析
- 使用 Spark SQL 和 PySpark 构建离线分析流水线
- 验证 Parquet、分区、AQE、Broadcast Join 等优化效果

### 讲解提示

重点说明为什么选择 Spark：数据具有时序性和多维指标特征，需要分布式读取、聚合和查询优化能力。

---

## 第 3 页：数据集介绍

### 页面内容

**数据文件**

`data/manufacturing_6G_dataset.csv`

**数据规模**

- 记录数：100000
- 设备数：50
- 产线数：10
- 文件大小：约 20MB
- 可扩展：通过 `scale_dataset.py` 放大到 100 万 / 500 万行

**主要字段**

- 时间与设备：Timestamp, Machine_ID, Operation_Mode
- 传感器：Temperature, Vibration, Power
- 网络：Latency, Packet Loss
- 生产：Defect Rate, Production Speed, Error Rate

### 讲解提示

说明当前实验使用项目中的 Kaggle 结构数据文件，备用脚本 `sample_data_generator.py` 只是缺少真实数据时使用。
同时说明 10 万行对 Spark 来说偏小，因此项目增加了数据扩容脚本，用于后续更明显地展示 Spark 的规模处理能力。

---

## 第 4 页：系统技术栈

### 页面内容

| 技术 | 作用 |
|---|---|
| Docker Compose | 容器编排 |
| Apache Spark 3.5.3 | 分布式计算 |
| PySpark | 数据清洗与分析 |
| HDFS | 分布式存储组件 |
| MongoDB / HBase | NoSQL 存储扩展 |
| Parquet | 列式存储 |
| Matplotlib / Seaborn | 图表生成 |

### 讲解提示

强调 Docker Compose 让实验环境可以复现，Spark 是核心计算层，Parquet 和 Spark SQL 是分析性能优化的重点。

---

## 第 5 页：系统架构

### 页面内容

```text
Kaggle 工业制造 CSV 数据
  -> PySpark 数据清洗
  -> Parquet 列式存储
  -> Spark SQL 分析模块
  -> 性能调优实验
  -> 图表与 HTML 报告
```

**Docker 服务**

- spark-master
- spark-worker-1 / spark-worker-2
- spark-submit
- namenode / datanode
- mongodb
- hbase

### 建议配图

画一张从 CSV 到 Spark 再到结果输出的流程图。

### 讲解提示

说明 `spark-submit` 是任务提交容器，启动后自动执行完整实验；输出通过 volume 映射回本地目录。

---

## 第 6 页：系统搭建与运行方式

### 页面内容

**启动命令**

```bash
docker compose up -d --build --force-recreate spark-submit
docker compose logs -f spark-submit
```

**核心提交命令**

```bash
/opt/spark/bin/spark-submit /opt/spark/main.py --step all \
  --input data/manufacturing_6G_dataset.csv
```

**输出目录**

- `data/clean_iot_data.parquet`
- `data/analysis_results`
- `data/performance_results`
- `charts`
- `report`

### 讲解提示

说明不能直接用 `python3 main.py`，因为 PySpark 依赖需要通过 Spark 提交入口加载。

---

## 第 7 页：数据清洗流程

### 页面内容

1. 读取 CSV，自动推断 Schema
2. 字段规范化：原始字段映射为统一字段
3. 时间格式转换：字符串转 Timestamp
4. 派生时间字段：date、hour、day_of_week、year_month
5. 派生设备字段：device_id、device_type、production_line
6. 规则异常标记：is_anomaly
7. 输出 Parquet 和 CSV

### 讲解提示

强调字段规范化是后续分析模块复用的基础；Parquet 输出是后续查询性能优化的关键。

---

## 第 8 页：Spark SQL 分析模块

### 页面内容

| 模块 | 分析目标 | 核心操作 |
|---|---|---|
| 设备概览 | 设备平均温度、振动、能耗 | groupBy + avg |
| 时序趋势 | 小时级温度和振动变化 | 时间聚合 |
| 异常检测 | 识别异常设备和异常记录 | 阈值过滤 |
| 健康评分 | 计算健康等级分布 | CASE WHEN + 聚合 |
| 产线效率 | 产出、能耗、质量分析 | groupBy + sum/avg |

### 讲解提示

这页讲系统“分析了什么”。五个模块分别对应设备、时间、异常、健康和产线效率五个业务维度。

---

## 第 9 页：分析结果汇总

### 页面内容

| 指标 | 结果 |
|---|---|
| 总设备数 | 50 |
| 总产线数 | 10 |
| 温度最高设备 | M033 |
| 最高平均温度 | 60.99 |
| 异常记录数 | 69880 |
| 异常比例 | 69.88% |
| 平均健康分 | 54.39 |
| 总产出 | 459282 |
| 总能耗 | 574592.92 |

### 讲解提示

说明当前数据中异常比例较高，健康评分偏中低，说明设备运行风险较明显，也说明阈值规则较敏感。

---

## 第 10 页：可视化图表展示

### 页面内容

**生成 5 张核心图表**

1. 温度 / 振动时序趋势
2. 异常次数 Top-N 设备
3. 各产线平均能耗对比
4. 健康等级分布
5. 性能优化对比

### 建议配图

插入：

- `charts/chart1_time_series.png`
- `charts/chart2_anomaly_top_n.png`
- `charts/chart4_health_distribution.png`

### 讲解提示

可以重点展示 2-3 张图，不必每张都展开；说明完整图表已集成到 `report/report.html`。

---

## 第 11 页：性能实验设计

### 页面内容

| 实验 | 对比对象 | 目的 |
|---|---|---|
| 实验 1 | CSV vs Parquet | 验证列式存储 |
| 实验 2 | 无分区 vs 日期分区 | 验证分区裁剪 |
| 实验 4 | Cache | 验证中间结果复用 |
| 实验 5 | AQE | 验证自适应执行 |
| 实验 6 | Broadcast Join | 验证小表广播 |

### 讲解提示

说明性能调优不是只看一个技术，而是根据数据格式、查询模式、执行计划分别优化。

---

## 第 12 页：性能实验结果

### 页面内容

| 实验 | 结果 |
|---|---|
| CSV 读取 | 2.0705s |
| Parquet 读取 | 0.3669s |
| Parquet 加速比 | 5.6432x |
| AQE 关闭 | 1.1620s |
| AQE 开启 | 0.4947s |
| AQE 加速比 | 2.3489x |
| 普通 Join | 0.6512s |
| Broadcast Join | 0.4690s |
| Broadcast 加速比 | 1.3885x |

### 建议配图

插入 `charts/chart5_performance_comparison.png`

### 讲解提示

强调 Parquet、AQE、Broadcast Join 在当前实验中有效；日期分区在小数据规模下没有加速，说明优化策略需要结合场景判断。

---

## 第 13 页：问题与解决

### 页面内容

| 问题 | 原因 | 解决方式 |
|---|---|---|
| 容器启动但不运行 | 只执行 tail | 改为自动执行 spark-submit |
| 找不到 pyspark | 直接用 python3 | 改用 `/opt/spark/bin/spark-submit` |
| 性能模块缺失 | 目录为空 | 补齐 performance_tuning 模块 |
| 图表中文乱码 | 容器缺 CJK 字体 | 安装并注册 Noto CJK |
| 图表函数报错 | 输入无 device_id | 兼容整体趋势数据 |

### 讲解提示

这页体现工程实践过程，不只是结果展示，也说明如何定位和解决问题。

---

## 第 14 页：总结与展望

### 页面内容

**实验成果**

- 搭建 Docker 化 Spark 大数据实验环境
- 完成 100000 条工业 IoT 数据清洗与分析
- 实现 5 个 Spark SQL 分析模块
- 完成多组性能调优实验
- 生成 5 张图表和 HTML 报告

**后续改进**

- 扩大数据规模到百万级以上
- 真正使用 Spark Standalone Worker 运行作业
- 增加 Structured Streaming 实时处理
- 引入机器学习异常检测
- 完善 MongoDB / HBase 结果写入

### 讲解提示

最后总结实验闭环：环境搭建、数据处理、分析、优化、展示全部完成，同时说明系统仍有扩展空间。
