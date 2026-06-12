"""
LLM 辅助报告生成模块

将 Spark SQL 查询结果自动解释为自然语言"设备运行状态报告"。

功能：
  1. 将统计数字转换为自然语言描述
  2. 生成设备状态摘要
  3. 标记关注设备和产线
  4. 输出格式化的运行报告
"""

import json
import logging
from typing import List, Dict, Optional

logger = logging.getLogger(__name__)


class ReportGenerator:
    """LLM 辅助报告生成器"""

    def __init__(self, use_llm: bool = False, api_key: str = None):
        """
        Args:
            use_llm: 是否使用 LLM API（默认使用规则模板）
            api_key: OpenAI API Key（可选）
        """
        self.use_llm = use_llm
        self.api_key = api_key

    def generate_device_report(self, device_metrics: List[Dict]) -> str:
        """
        生成单台设备运行报告

        Args:
            device_metrics: 设备指标列表 [{"device_id": "M001", "avg_temp": 72.3, ...}]

        Returns:
            自然语言报告
        """
        if not device_metrics:
            return "无设备数据"

        reports = []
        for dev in device_metrics[:5]:  # 只生成前 5 台的报告
            did = dev.get("device_id", "未知")
            temp = dev.get("avg_temperature", 0)
            vib = dev.get("avg_vibration", 0)
            energy = dev.get("avg_energy", 0)
            quality = dev.get("avg_quality", 80)
            latency = dev.get("avg_latency", 0)

            # 状态判断
            issues = []
            if temp > 75:
                issues.append(f"温度偏高（{temp}°C）")
            if vib > 3.0:
                issues.append(f"振动偏大（{vib} Hz）")
            if energy > 8.0:
                issues.append(f"能耗较高（{energy} kW）")
            if latency > 40:
                issues.append(f"网络延迟较高（{latency} ms）")
            if quality < 70:
                issues.append(f"质量评分偏低（{quality}）")

            if not issues:
                status = "运行正常"
                report = (
                    f"**设备 {did}**：{status}。"
                    f"平均温度 {temp}°C，振动 {vib} mm/s，"
                    f"能耗 {energy} kWh，质量评分 {quality}。"
                )
            else:
                status = "需关注"
                issues_str = "、".join(issues)
                report = (
                    f"**设备 {did}**：{status}。存在以下问题：{issues_str}。"
                    f"平均温度 {temp}°C，振动 {vib} mm/s，"
                    f"能耗 {energy} kWh。建议检查设备运行状态。"
                )

            reports.append(report)

        return "\n\n".join(reports)

    def generate_daily_summary(self, device_metrics: List[Dict],
                               anomaly_counts: List[Dict] = None,
                               health_scores: List[Dict] = None) -> str:
        """
        生成设备运行日摘要

        Args:
            device_metrics: 设备指标
            anomaly_counts: 异常统计
            health_scores: 健康评分

        Returns:
            摘要报告
        """
        lines = []
        lines.append("# 工业 IoT 设备运行状态日报\n")

        # 总体概览
        total_devices = len(device_metrics) if device_metrics else 0
        lines.append(f"## 📊 总体概览")
        lines.append(f"- 监控设备总数：{total_devices} 台")

        if health_scores:
            unhealthy = sum(1 for h in health_scores if h.get("avg_health_score", 100) < 60)
            healthy = sum(1 for h in health_scores if h.get("avg_health_score", 0) >= 80)
            lines.append(f"- 健康设备：{healthy} 台")
            lines.append(f"- 需关注设备：{unhealthy} 台")

        if anomaly_counts:
            total_anomalies = sum(a.get("anomaly_count", 0) for a in anomaly_counts)
            lines.append(f"- 今日异常事件：{total_anomalies} 次")

        # 异常设备 Top
        if anomaly_counts:
            lines.append(f"\n## ⚠️ 异常设备 Top-5")
            for i, a in enumerate(sorted(anomaly_counts,
                                          key=lambda x: x.get("anomaly_count", 0),
                                          reverse=True)[:5]):
                lines.append(
                    f"{i+1}. 设备 {a.get('device_id')}："
                    f"异常 {a.get('anomaly_count')} 次"
                )

        # 健康评分排名
        if health_scores:
            lines.append(f"\n## ❤️ 健康评分最低设备 Top-3")
            worst = sorted(health_scores, key=lambda x: x.get("avg_health_score", 100))[:3]
            for i, h in enumerate(worst):
                lines.append(
                    f"{i+1}. 设备 {h.get('device_id')}："
                    f"健康分 {h.get('avg_health_score')}"
                )

        # 详细报告
        lines.append(f"\n## 🔧 详细设备报告")
        lines.append(self.generate_device_report(device_metrics))

        return "\n".join(lines)

    def generate_abnormal_alert(self, anomaly_record: Dict) -> str:
        """
        生成异常警报

        Args:
            anomaly_record: 异常记录

        Returns:
            警报文本
        """
        device_id = anomaly_record.get("device_id", "未知")
        timestamp = anomaly_record.get("timestamp", "未知")
        reason = anomaly_record.get("anomaly_reason", "异常")
        temp = anomaly_record.get("temperature", "N/A")
        vib = anomaly_record.get("vibration", "N/A")
        energy = anomaly_record.get("energy_consumption", "N/A")
        line = anomaly_record.get("production_line", "未知")

        return (
            f"🚨 **设备异常警报**\n\n"
            f"**时间**：{timestamp}\n"
            f"**设备**：{device_id}（产线 {line}）\n"
            f"**异常类型**：{reason}\n"
            f"**传感器读数**：温度 {temp}°C，振动 {vib} mm/s，能耗 {energy} kWh\n"
            f"**建议操作**：请及时检查设备运行状态，必要时停机维护。"
        )

    def generate_performance_insight(self, perf_results: Dict) -> str:
        """
        生成性能优化洞察

        Args:
            perf_results: 性能实验结果

        Returns:
            洞察文本
        """
        lines = []
        lines.append("# Spark SQL 性能调优分析报告\n")

        total_speedup = 1.0
        for exp_name, exp_data in perf_results.items():
            comparison = exp_data.get("comparison", {})
            speedup = comparison.get("speedup_factor") or comparison.get("total_speedup", 1)
            improvement = comparison.get("improvement_pct") or comparison.get("total_improvement_pct", 0)

            if speedup and speedup > 1:
                lines.append(f"- **{exp_name}**：加速 {speedup:.1f}x，性能提升 {improvement:.1f}%")
                total_speedup *= speedup

        lines.append(f"\n### 结论")
        lines.append(
            f"通过 Parquet 列式存储、分区裁剪、Cache 缓存、"
            f"AQE 自适应执行和 Broadcast Join 等优化手段，"
            f"综合查询性能提升约 {total_speedup:.1f}x。"
        )

        return "\n".join(lines)


def main():
    """主入口 - 生成演示报告"""
    generator = ReportGenerator()

    # 模拟数据
    device_metrics = [
        {"device_id": "M001", "avg_temperature": 72.3, "avg_vibration": 0.45,
         "avg_energy": 85.2, "avg_quality": 92.1, "avg_latency": 25.3},
        {"device_id": "M003", "avg_temperature": 81.5, "avg_vibration": 0.68,
         "avg_energy": 128.7, "avg_quality": 78.5, "avg_latency": 45.2},
        {"device_id": "M005", "avg_temperature": 65.8, "avg_vibration": 0.32,
         "avg_energy": 72.3, "avg_quality": 95.0, "avg_latency": 18.7},
    ]

    anomaly_counts = [
        {"device_id": "M003", "anomaly_count": 18},
        {"device_id": "M007", "anomaly_count": 12},
        {"device_id": "M001", "anomaly_count": 5},
    ]

    health_scores = [
        {"device_id": "M001", "avg_health_score": 85.0},
        {"device_id": "M003", "avg_health_score": 52.5},
        {"device_id": "M005", "avg_health_score": 92.0},
    ]

    # 生成报告
    print("\n" + "=" * 60)
    print("📝 LLM 辅助报告示例")
    print("=" * 60)

    print("\n--- 设备运行报告 ---")
    print(generator.generate_device_report(device_metrics))

    print("\n\n--- 异常警报示例 ---")
    anomaly = {
        "timestamp": "2024-01-05 14:32:00",
        "device_id": "M003",
        "production_line": "L02",
        "temperature": 87.3,
        "vibration": 0.82,
        "energy_consumption": 165.8,
        "anomaly_reason": "高温 + 振动过大"
    }
    print(generator.generate_abnormal_alert(anomaly))

    print("\n\n--- 性能洞察 ---")
    perf_results = {
        "CSV→Parquet": {"comparison": {"speedup_factor": 3.2, "improvement_pct": 68.5}},
        "分区优化": {"comparison": {"speedup_factor": 2.8, "improvement_pct": 64.3}},
        "Cache": {"comparison": {"speedup_factor": 3.5, "improvement_pct": 71.4}},
        "AQE": {"comparison": {"speedup_factor": 2.1, "improvement_pct": 52.4}},
        "Broadcast Join": {"comparison": {"speedup_factor": 4.0, "improvement_pct": 75.0}},
    }
    print(generator.generate_performance_insight(perf_results))


if __name__ == "__main__":
    main()
