"""
综合报告可视化

将所有分析结果汇总到一个 HTML 报告中。
"""

import os
import json
import base64
from io import BytesIO
import logging

logger = logging.getLogger(__name__)


class ReportVisualizer:
    """综合报告生成器"""

    def __init__(self, output_dir: str = "report"):
        self.output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)

    def generate_html_report(self, charts: dict = None,
                             analysis_summary: dict = None,
                             perf_summary: dict = None) -> str:
        """
        生成 HTML 格式的综合报告

        Args:
            charts: {name: path} 图表路径字典
            analysis_summary: 分析结果摘要
            perf_summary: 性能优化摘要

        Returns:
            HTML 文件路径
        """
        # 将图片转为 Base64 嵌入 HTML
        chart_html = ""
        chart_order = ["chart1", "chart2", "chart3", "chart4", "chart5"]
        chart_titles = {
            "chart1": "温度 / 振动时序趋势",
            "chart2": "设备异常次数 Top-N",
            "chart3": "产线能耗对比",
            "chart4": "健康等级分布",
            "chart5": "性能优化对比"
        }

        if charts:
            for name in chart_order:
                if name in charts and os.path.exists(charts[name]):
                    with open(charts[name], "rb") as f:
                        b64 = base64.b64encode(f.read()).decode()
                    chart_html += f"""
                    <div class="chart-card">
                        <h3>{chart_titles.get(name, name)}</h3>
                        <img src="data:image/png;base64,{b64}"
                             alt="{name}" style="max-width:100%;">
                    </div>
                    """
                else:
                    chart_html += f"""
                    <div class="chart-card">
                        <h3>{chart_titles.get(name, name)}</h3>
                        <p style="color:#999;">图表待生成</p>
                    </div>
                    """

        # 分析摘要 HTML
        analysis_html = ""
        if analysis_summary:
            analysis_html = "<div class='summary-section'>\n"
            analysis_html += "<h2>分析结果摘要</h2>\n"

            for key, value in analysis_summary.items():
                if isinstance(value, dict):
                    analysis_html += f"<h3>{key}</h3>\n<ul>\n"
                    for k, v in value.items():
                        if isinstance(v, float):
                            v = f"{v:.2f}"
                        analysis_html += f"<li><strong>{k}:</strong> {v}</li>\n"
                    analysis_html += "</ul>\n"

            analysis_html += "</div>\n"

        # 性能摘要 HTML
        perf_html = ""
        if perf_summary:
            perf_html = "<div class='summary-section'>\n"
            perf_html += "<h2>性能优化结果</h2>\n"
            perf_html += "<table><tr><th>实验</th><th>优化前 (s)</th><th>优化后 (s)</th><th>加速比</th></tr>\n"

            for exp_name, exp_data in perf_summary.items():
                before = exp_data.get("before", "-")
                after = exp_data.get("after", "-")
                speedup = exp_data.get("speedup", "-")
                perf_html += f"<tr><td>{exp_name}</td><td>{before}</td><td>{after}</td><td>{speedup}x</td></tr>\n"

            perf_html += "</table>\n</div>\n"

        # 完整 HTML
        html = f"""
        <!DOCTYPE html>
        <html lang="zh-CN">
        <head>
            <meta charset="UTF-8">
            <title>工业 IoT 传感器数据分析报告</title>
            <style>
                body {{
                    font-family: 'Segoe UI', Arial, sans-serif;
                    margin: 0;
                    padding: 20px;
                    background: #f5f7fa;
                    color: #333;
                }}
                .header {{
                    background: linear-gradient(135deg, #1976D2, #42A5F5);
                    color: white;
                    padding: 30px;
                    border-radius: 12px;
                    margin-bottom: 24px;
                    text-align: center;
                }}
                .header h1 {{ margin: 0; font-size: 28px; }}
                .header p {{ margin: 8px 0 0; opacity: 0.9; }}
                .chart-grid {{
                    display: grid;
                    grid-template-columns: 1fr 1fr;
                    gap: 20px;
                    margin-bottom: 24px;
                }}
                .chart-card {{
                    background: white;
                    border-radius: 10px;
                    padding: 20px;
                    box-shadow: 0 2px 8px rgba(0,0,0,0.08);
                }}
                .chart-card h3 {{
                    margin: 0 0 16px;
                    color: #1976D2;
                    font-size: 16px;
                }}
                .chart-card img {{
                    border-radius: 6px;
                }}
                .chart-full {{
                    grid-column: 1 / -1;
                }}
                .summary-section {{
                    background: white;
                    border-radius: 10px;
                    padding: 20px 24px;
                    margin-bottom: 20px;
                    box-shadow: 0 2px 8px rgba(0,0,0,0.08);
                }}
                .summary-section h2 {{
                    color: #1976D2;
                    border-bottom: 2px solid #e0e0e0;
                    padding-bottom: 8px;
                }}
                table {{
                    width: 100%;
                    border-collapse: collapse;
                    margin: 12px 0;
                }}
                th, td {{
                    padding: 10px 14px;
                    text-align: left;
                    border-bottom: 1px solid #e0e0e0;
                }}
                th {{ background: #f0f4f8; font-weight: 600; }}
                .footer {{
                    text-align: center;
                    color: #999;
                    font-size: 13px;
                    padding: 20px 0;
                }}
            </style>
        </head>
        <body>
            <div class="header">
                <h1>🏭 工业 IoT 传感器数据分析与性能调优报告</h1>
                <p>基于 PySpark 的智能制造时序数据处理 | 数据源: Intelligent Manufacturing Dataset</p>
            </div>

            <div class="chart-grid">
                {chart_html}
            </div>

            {analysis_html}

            {perf_html}

            <div class="footer">
                <p>课程设计 · 基于 PySpark 的工业 IoT 传感器时序数据分析与性能调优研究</p>
            </div>
        </body>
        </html>
        """

        html_path = os.path.join(self.output_dir, "report.html")
        with open(html_path, "w", encoding="utf-8") as f:
            f.write(html)

        logger.info(f"报告已生成: {html_path}")
        return html_path

    def generate_markdown_summary(self, analysis_report: dict = None,
                                  perf_results: dict = None) -> str:
        """
        生成 Markdown 格式分析摘要

        Args:
            analysis_report: 分析报告
            perf_results: 性能结果

        Returns:
            Markdown 文本
        """
        lines = []
        lines.append("# 📊 工业 IoT 传感器数据分析摘要\n")

        if analysis_report:
            for module, data in analysis_report.items():
                lines.append(f"## {module}")
                if isinstance(data, dict):
                    for k, v in data.items():
                        lines.append(f"- **{k}**: {v}")
                lines.append("")

        if perf_results:
            lines.append("## ⚡ 性能优化结果\n")
            lines.append("| 实验 | 加速比 | 说明 |")
            lines.append("|------|--------|------|")
            for exp, data in perf_results.items():
                speedup = data.get("comparison", {}).get("speedup_factor", "-")
                desc = data.get("conclusion", "")
                lines.append(f"| {exp} | {speedup}x | {desc[:60]}... |")

        return "\n".join(lines)


def main():
    """主入口 - 生成演示报告"""
    import sys
    output_dir = sys.argv[1] if len(sys.argv) > 1 else "report"

    visualizer = ReportVisualizer(output_dir)

    # 从 charts 目录查找图片
    charts = {}
    charts_dir = os.path.join(os.path.dirname(output_dir), "charts")
    if os.path.exists(charts_dir):
        for f in os.listdir(charts_dir):
            if f.endswith(".png"):
                name = f.replace(".png", "")
                charts[name] = os.path.join(charts_dir, f)

    html_path = visualizer.generate_html_report(charts)
    print(f"报告已生成: {html_path}")

    # 生成 Markdown 摘要
    md = visualizer.generate_markdown_summary()
    md_path = os.path.join(output_dir, "summary.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(md)
    print(f"摘要已生成: {md_path}")


if __name__ == "__main__":
    main()
