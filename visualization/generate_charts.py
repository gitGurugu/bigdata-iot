"""
可视化图表生成模块

生成 5 张核心图表：
1. 温度 / 振动随时间变化折线图
2. 不同设备异常次数 Top-N 柱状图
3. 不同产线平均能耗对比柱状图
4. 设备健康等级分布饼图
5. Spark 查询性能优化对比柱状图
"""

import pandas as pd
import matplotlib
matplotlib.use('Agg')  # 无 GUI 后端
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
from matplotlib import font_manager
import seaborn as sns
import json
import os
import logging

logger = logging.getLogger(__name__)


def configure_chinese_font():
    """Configure a CJK-capable font for Docker/headless Matplotlib."""
    font_files = [
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/opentype/noto/NotoSerifCJK-Regular.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    ]
    font_names = ["Noto Sans CJK SC", "Noto Sans CJK JP", "Noto Sans CJK TC", "SimHei"]

    for font_file in font_files:
        if os.path.exists(font_file):
            font_manager.fontManager.addfont(font_file)
            font_name = font_manager.FontProperties(fname=font_file).get_name()
            plt.rcParams["font.family"] = "sans-serif"
            plt.rcParams["font.sans-serif"] = [font_name, *font_names, "DejaVu Sans"]
            plt.rcParams["axes.unicode_minus"] = False
            return font_name

    plt.rcParams["font.family"] = "sans-serif"
    plt.rcParams["font.sans-serif"] = [*font_names, "DejaVu Sans"]
    plt.rcParams["axes.unicode_minus"] = False
    return None


configure_chinese_font()

# 配色方案
COLORS = ['#2196F3', '#FF5722', '#4CAF50', '#FFC107', '#9C27B0',
          '#00BCD4', '#FF9800', '#795548', '#607D8B', '#E91E63']


class ChartGenerator:
    """图表生成器"""

    def __init__(self, output_dir: str = "charts"):
        self.output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)
        sns.set_style("whitegrid")
        configure_chinese_font()

    def _save_fig(self, fig, filename: str, dpi: int = 150):
        """保存图表"""
        path = os.path.join(self.output_dir, filename)
        fig.savefig(path, dpi=dpi, bbox_inches='tight')
        plt.close(fig)
        logger.info(f"图表已保存: {path}")
        return path

    def chart1_time_series(self, data_path: str, top_n: int = 3) -> str:
        """
        图表1：温度 / 振动随时间变化折线图

        Args:
            data_path: 小时级趋势 CSV 路径
            top_n: 展示前 N 台设备

        Returns:
            图片路径
        """
        try:
            df = pd.read_csv(data_path)
        except Exception as e:
            logger.warning(f"读取数据失败: {e}")
            return self._create_demo_chart1()

        top_devices = []

        # 选择温度最高的 top_n 台设备；如果输入是整体小时趋势，则直接画整体曲线。
        if "device_id" in df.columns and "avg_temperature" in df.columns:
            top_devices = (
                df.groupby("device_id")["avg_temperature"]
                .mean()
                .sort_values(ascending=False)
                .head(top_n)
                .index
            )
            plot_df = df[df["device_id"].isin(top_devices)].copy()
        else:
            plot_df = df.head(100)

        fig, axes = plt.subplots(2, 1, figsize=(14, 10))

        # 子图1：温度趋势
        ax1 = axes[0]
        if "hour" in plot_df.columns and "avg_temperature" in plot_df.columns:
            if top_devices:
                for i, dev in enumerate(top_devices[:top_n]):
                    dev_data = plot_df[plot_df["device_id"] == dev]
                    ax1.plot(dev_data["hour"], dev_data["avg_temperature"],
                             label=f"{dev}", color=COLORS[i % len(COLORS)],
                             linewidth=1.5, alpha=0.8)
                ax1.legend(loc='best')
            else:
                ax1.plot(plot_df["hour"], plot_df["avg_temperature"],
                         label="overall", color=COLORS[0],
                         linewidth=1.8, alpha=0.9)
                ax1.legend(loc='best')
            ax1.set_title("设备温度随时间变化趋势", fontsize=14, fontweight='bold')
            ax1.set_xlabel("时间", fontsize=11)
            ax1.set_ylabel("平均温度 (°C)", fontsize=11)
            ax1.xaxis.set_major_locator(ticker.MaxNLocator(8))
            ax1.tick_params(axis='x', rotation=30)
            ax1.grid(True, alpha=0.3)

        # 子图2：振动趋势
        ax2 = axes[1]
        if "hour" in plot_df.columns and "avg_vibration" in plot_df.columns:
            if top_devices:
                for i, dev in enumerate(top_devices[:top_n]):
                    dev_data = plot_df[plot_df["device_id"] == dev]
                    ax2.plot(dev_data["hour"], dev_data["avg_vibration"],
                             label=f"{dev}", color=COLORS[i % len(COLORS)],
                             linewidth=1.5, alpha=0.8)
                ax2.legend(loc='best')
            else:
                ax2.plot(plot_df["hour"], plot_df["avg_vibration"],
                         label="overall", color=COLORS[1],
                         linewidth=1.8, alpha=0.9)
                ax2.legend(loc='best')
            ax2.set_title("设备振动随时间变化趋势", fontsize=14, fontweight='bold')
            ax2.set_xlabel("时间", fontsize=11)
            ax2.set_ylabel("平均振动 (mm/s)", fontsize=11)
            ax2.xaxis.set_major_locator(ticker.MaxNLocator(8))
            ax2.tick_params(axis='x', rotation=30)
            ax2.grid(True, alpha=0.3)

        plt.tight_layout()
        return self._save_fig(fig, "chart1_time_series.png")

    def chart2_anomaly_top_n(self, data_path: str, top_n: int = 10) -> str:
        """
        图表2：不同设备异常次数 Top-N 柱状图

        Args:
            data_path: 设备异常统计 CSV 路径

        Returns:
            图片路径
        """
        try:
            df = pd.read_csv(data_path)
        except Exception:
            return self._create_demo_chart2()

        if "device_id" not in df.columns or "anomaly_count" not in df.columns:
            return self._create_demo_chart2()

        top_df = df.sort_values("anomaly_count", ascending=False).head(top_n)

        fig, ax = plt.subplots(figsize=(12, 6))
        bars = ax.barh(range(len(top_df)), top_df["anomaly_count"].values,
                       color=COLORS[:len(top_df)], edgecolor='white')

        ax.set_yticks(range(len(top_df)))
        ax.set_yticklabels(top_df["device_id"].values)
        ax.set_xlabel("异常次数", fontsize=12)
        ax.set_title(f"设备异常次数 Top-{top_n}", fontsize=14, fontweight='bold')
        ax.invert_yaxis()

        # 添加数值标签
        for bar, val in zip(bars, top_df["anomaly_count"].values):
            ax.text(bar.get_width() + 0.5, bar.get_y() + bar.get_height() / 2,
                    f'{int(val)}', va='center', fontsize=10)

        plt.tight_layout()
        return self._save_fig(fig, "chart2_anomaly_top_n.png")

    def chart3_line_energy_comparison(self, data_path: str) -> str:
        """
        图表3：不同产线平均能耗对比柱状图

        Args:
            data_path: 产线统计 CSV 路径

        Returns:
            图片路径
        """
        try:
            df = pd.read_csv(data_path)
        except Exception:
            return self._create_demo_chart3()

        if "production_line" not in df.columns or "avg_energy" not in df.columns:
            return self._create_demo_chart3()

        fig, ax = plt.subplots(figsize=(10, 6))
        lines = df["production_line"].values
        energies = df["avg_energy"].values

        bars = ax.bar(range(len(lines)), energies, color=COLORS[:len(lines)],
                      edgecolor='white', width=0.6)

        ax.set_xticks(range(len(lines)))
        ax.set_xticklabels(lines, rotation=45)
        ax.set_ylabel("平均能耗 (kWh)", fontsize=12)
        ax.set_title("各产线平均能耗对比", fontsize=14, fontweight='bold')

        # 数值标签
        for bar, val in zip(bars, energies):
            ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.5,
                    f'{val:.1f}', ha='center', fontsize=9)

        plt.tight_layout()
        return self._save_fig(fig, "chart3_line_energy.png")

    def chart4_health_distribution(self, data_path: str) -> str:
        """
        图表4：设备健康等级分布饼图

        Args:
            data_path: 健康等级分布 CSV 路径

        Returns:
            图片路径
        """
        try:
            df = pd.read_csv(data_path)
        except Exception:
            return self._create_demo_chart4()

        if "health_level" not in df.columns:
            return self._create_demo_chart4()

        count_col = [c for c in ["count", "record_count", "Count"] if c in df.columns]
        if not count_col:
            return self._create_demo_chart4()

        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

        # 饼图
        labels = df["health_level"].values
        sizes = df[count_col[0]].values
        colors_pie = {'健康': '#4CAF50', '关注': '#FFC107',
                      '预警': '#FF9800', '危险': '#F44336'}
        pie_colors = [colors_pie.get(l, '#9E9E9E') for l in labels]

        wedges, texts, autotexts = ax1.pie(
            sizes, labels=labels, autopct='%1.1f%%',
            colors=pie_colors, startangle=90,
            textprops={'fontsize': 11}
        )
        ax1.set_title("设备健康等级分布", fontsize=14, fontweight='bold')

        # 柱状图
        bars = ax2.bar(range(len(labels)), sizes, color=pie_colors, edgecolor='white')
        ax2.set_xticks(range(len(labels)))
        ax2.set_xticklabels(labels)
        ax2.set_ylabel("记录数", fontsize=12)
        ax2.set_title("各等级记录数量", fontsize=14, fontweight='bold')

        for bar, val in zip(bars, sizes):
            ax2.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.5,
                     f'{int(val)}', ha='center', fontsize=10)

        plt.tight_layout()
        return self._save_fig(fig, "chart4_health_distribution.png")

    def chart5_performance_comparison(self, perf_data: dict = None) -> str:
        """
        图表5：Spark 查询性能优化对比柱状图

        Args:
            perf_data: 性能实验结果字典

        Returns:
            图片路径
        """
        if perf_data is None:
            return self._create_demo_chart5()

        experiments = []
        durations_before = []
        durations_after = []

        if "exp1" in perf_data:
            experiments.append("CSV → Parquet")
            durations_before.append(perf_data["exp1"].get("csv", {}).get("duration_sec", 10))
            durations_after.append(perf_data["exp1"].get("parquet", {}).get("duration_sec", 3))

        if "exp2" in perf_data:
            experiments.append("分区优化")
            durations_before.append(perf_data["exp2"].get("single_day", {}).get("unpartitioned_sec", 5))
            durations_after.append(perf_data["exp2"].get("single_day", {}).get("partitioned_sec", 2))

        if "exp4" in perf_data:
            experiments.append("Cache")
            durations_before.append(perf_data["exp4"].get("no_cache", {}).get("total_duration_sec", 8))
            durations_after.append(perf_data["exp4"].get("with_cache", {}).get("total_duration_sec", 3))

        if "exp5" in perf_data:
            experiments.append("AQE")
            durations_before.append(perf_data["exp5"].get("aqe_off", {}).get("total_sec", 6))
            durations_after.append(perf_data["exp5"].get("aqe_on", {}).get("total_sec", 3.5))

        if "exp6" in perf_data:
            experiments.append("Broadcast Join")
            durations_before.append(perf_data["exp6"].get("sort_merge_join", {}).get("duration_sec", 4))
            durations_after.append(perf_data["exp6"].get("broadcast_hash_join", {}).get("duration_sec", 1.5))

        if not experiments:
            return self._create_demo_chart5()

        fig, ax = plt.subplots(figsize=(12, 6))
        x = range(len(experiments))
        width = 0.35

        bars1 = ax.bar([i - width/2 for i in x], durations_before, width,
                        label='优化前', color='#FF7043', edgecolor='white')
        bars2 = ax.bar([i + width/2 for i in x], durations_after, width,
                        label='优化后', color='#66BB6A', edgecolor='white')

        ax.set_xticks(list(x))
        ax.set_xticklabels(experiments, fontsize=11)
        ax.set_ylabel("查询耗时 (秒)", fontsize=12)
        ax.set_title("Spark SQL 查询性能优化对比", fontsize=14, fontweight='bold')
        ax.legend(fontsize=11)
        ax.grid(True, alpha=0.3, axis='y')

        # 数值标签
        for bar in bars1:
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.1,
                    f'{bar.get_height():.1f}s', ha='center', fontsize=9)
        for bar in bars2:
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.1,
                    f'{bar.get_height():.1f}s', ha='center', fontsize=9)

        plt.tight_layout()
        return self._save_fig(fig, "chart5_performance_comparison.png")

    def _create_demo_chart1(self) -> str:
        """生成演示版图表1"""
        fig, axes = plt.subplots(2, 1, figsize=(14, 10))
        hours = [f"{h:02d}:00" for h in range(24)]
        import numpy as np

        for ax, metric, title, ylabel in [
            (axes[0], "temperature", "设备温度随时间变化趋势（演示数据）", "温度 (°C)"),
            (axes[1], "vibration", "设备振动随时间变化趋势（演示数据）", "振动 (mm/s)")
        ]:
            for i, dev in enumerate(["M001", "M003", "M005"]):
                base = 50 if metric == "temperature" else 0.3
                amp = 10 if metric == "temperature" else 0.15
                noise = np.random.normal(0, 2 if metric == "temperature" else 0.05, 24)
                values = base + amp * np.sin(np.linspace(0, 4*np.pi, 24)) + np.cumsum(noise) * 0.1
                ax.plot(hours, values, label=dev, color=COLORS[i], linewidth=1.5)

            ax.set_title(title, fontsize=13, fontweight='bold')
            ax.set_xlabel("时间", fontsize=11)
            ax.set_ylabel(ylabel, fontsize=11)
            ax.legend()
            ax.grid(True, alpha=0.3)
            ax.set_xticks(hours[::3])

        plt.tight_layout()
        return self._save_fig(fig, "chart1_time_series.png")

    def _create_demo_chart2(self) -> str:
        """生成演示版图表2"""
        fig, ax = plt.subplots(figsize=(12, 6))
        devices = [f"M{str(i).zfill(3)}" for i in range(1, 11)]
        counts = [85, 72, 63, 58, 45, 38, 32, 28, 21, 15]

        bars = ax.barh(range(len(devices)), counts, color=COLORS, edgecolor='white')
        ax.set_yticks(range(len(devices)))
        ax.set_yticklabels(devices)
        ax.set_xlabel("异常次数", fontsize=12)
        ax.set_title("设备异常次数 Top-10（演示数据）", fontsize=14, fontweight='bold')
        ax.invert_yaxis()

        for bar, val in zip(bars, counts):
            ax.text(bar.get_width() + 0.5, bar.get_y() + bar.get_height()/2,
                    f'{val}', va='center', fontsize=10)

        plt.tight_layout()
        return self._save_fig(fig, "chart2_anomaly_top_n.png")

    def _create_demo_chart3(self) -> str:
        """生成演示版图表3"""
        fig, ax = plt.subplots(figsize=(10, 6))
        lines = [f"L{str(i).zfill(2)}" for i in range(1, 11)]
        energies = [75.3, 68.7, 82.1, 59.4, 71.8, 65.2, 78.9, 63.5, 87.2, 70.1]

        bars = ax.bar(range(len(lines)), energies, color=COLORS[:len(lines)],
                      edgecolor='white', width=0.6)
        ax.set_xticks(range(len(lines)))
        ax.set_xticklabels(lines, rotation=45)
        ax.set_ylabel("平均能耗 (kWh)", fontsize=12)
        ax.set_title("各产线平均能耗对比（演示数据）", fontsize=14, fontweight='bold')

        for bar, val in zip(bars, energies):
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.5,
                    f'{val:.1f}', ha='center', fontsize=9)

        plt.tight_layout()
        return self._save_fig(fig, "chart3_line_energy.png")

    def _create_demo_chart4(self) -> str:
        """生成演示版图表4"""
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
        labels = ['健康', '关注', '预警', '危险']
        sizes = [58000, 18500, 7200, 1300]
        colors_pie = ['#4CAF50', '#FFC107', '#FF9800', '#F44336']

        ax1.pie(sizes, labels=labels, autopct='%1.1f%%',
                colors=colors_pie, startangle=90, textprops={'fontsize': 11})
        ax1.set_title("设备健康等级分布（演示数据）", fontsize=14, fontweight='bold')

        bars = ax2.bar(range(len(labels)), sizes, color=colors_pie, edgecolor='white')
        ax2.set_xticks(range(len(labels)))
        ax2.set_xticklabels(labels)
        ax2.set_ylabel("记录数")
        ax2.set_title("各等级记录数量", fontsize=14, fontweight='bold')

        for bar, val in zip(bars, sizes):
            ax2.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.5,
                     f'{val:,}', ha='center', fontsize=9)

        plt.tight_layout()
        return self._save_fig(fig, "chart4_health_distribution.png")

    def _create_demo_chart5(self) -> str:
        """生成演示版图表5"""
        fig, ax = plt.subplots(figsize=(12, 6))
        experiments = ['CSV→Parquet', '分区优化', 'Cache', 'AQE', 'Broadcast Join']
        before = [10.2, 5.8, 8.5, 6.3, 4.7]
        after = [2.8, 1.9, 2.5, 3.1, 1.2]

        x = range(len(experiments))
        width = 0.35

        bars1 = ax.bar([i - width/2 for i in x], before, width,
                       label='优化前', color='#FF7043', edgecolor='white')
        bars2 = ax.bar([i + width/2 for i in x], after, width,
                       label='优化后', color='#66BB6A', edgecolor='white')

        ax.set_xticks(list(x))
        ax.set_xticklabels(experiments, fontsize=11)
        ax.set_ylabel("查询耗时 (秒)", fontsize=12)
        ax.set_title("Spark SQL 查询性能优化对比（演示数据）", fontsize=14, fontweight='bold')
        ax.legend(fontsize=11)
        ax.grid(True, alpha=0.3, axis='y')

        for bar in bars1:
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.1,
                    f'{bar.get_height():.1f}s', ha='center', fontsize=9)
        for bar in bars2:
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.1,
                    f'{bar.get_height():.1f}s', ha='center', fontsize=9)

        plt.tight_layout()
        return self._save_fig(fig, "chart5_performance_comparison.png")

    def generate_all_charts(self, analysis_results_dir: str = None,
                            performance_json: str = None) -> dict:
        """
        生成所有图表

        Args:
            analysis_results_dir: 分析结果目录
            performance_json: 性能实验结果 JSON 路径

        Returns:
            {chart_name: path} 字典
        """
        print("=" * 60)
        print("📊 生成可视化图表")
        print("=" * 60)

        charts = {}

        # 尝试加载真实数据，否则使用演示数据
        module1_dir = os.path.join(analysis_results_dir, "module1") if analysis_results_dir else None
        module2_dir = os.path.join(analysis_results_dir, "module2") if analysis_results_dir else None
        module3_dir = os.path.join(analysis_results_dir, "module3") if analysis_results_dir else None
        module4_dir = os.path.join(analysis_results_dir, "module4") if analysis_results_dir else None

        # 图表1: 时序趋势
        ts_path = None
        if module2_dir:
            ts_csv_dir = os.path.join(module2_dir, "hourly_trend")
            if os.path.exists(ts_csv_dir):
                ts_files = [f for f in os.listdir(ts_csv_dir) if f.endswith(".csv")]
                if ts_files:
                    ts_path = os.path.join(ts_csv_dir, ts_files[0])
        charts["chart1"] = self.chart1_time_series(ts_path)

        # 图表2: 异常 Top-N
        anomaly_path = None
        if module3_dir:
            anomaly_csv_dir = os.path.join(module3_dir, "device_anomaly_summary")
            if os.path.exists(anomaly_csv_dir):
                an_files = [f for f in os.listdir(anomaly_csv_dir) if f.endswith(".csv")]
                if an_files:
                    anomaly_path = os.path.join(anomaly_csv_dir, an_files[0])
        charts["chart2"] = self.chart2_anomaly_top_n(anomaly_path)

        # 图表3: 产线能耗
        line_path = None
        if module1_dir:
            line_csv_dir = os.path.join(module1_dir, "line_load")
            if os.path.exists(line_csv_dir):
                lf = [f for f in os.listdir(line_csv_dir) if f.endswith(".csv")]
                if lf:
                    line_path = os.path.join(line_csv_dir, lf[0])
        charts["chart3"] = self.chart3_line_energy_comparison(line_path)

        # 图表4: 健康分布
        health_path = None
        if module4_dir:
            health_csv_dir = os.path.join(module4_dir, "health_scores")
            if os.path.exists(health_csv_dir):
                hf = [f for f in os.listdir(health_csv_dir) if f.endswith(".csv")]
                if hf:
                    health_path = os.path.join(health_csv_dir, hf[0])
        charts["chart4"] = self.chart4_health_distribution(health_path)

        # 图表5: 性能对比
        perf_data = None
        if performance_json and os.path.exists(performance_json):
            try:
                with open(performance_json) as f:
                    perf_data = json.load(f)
            except Exception:
                pass
        charts["chart5"] = self.chart5_performance_comparison(perf_data)

        print(f"\n✅ 生成 {len(charts)} 张图表:")
        for name, path in charts.items():
            print(f"  {name}: {path}")

        return charts


def main():
    """主入口 - 生成演示图表"""
    import sys
    output_dir = sys.argv[1] if len(sys.argv) > 1 else "charts"

    generator = ChartGenerator(output_dir)
    charts = generator.generate_all_charts()

    print(f"\n所有图表已保存至 {output_dir}/ 目录")


if __name__ == "__main__":
    main()
