"""
HBase 结果存储模块

将设备状态数据写入 HBase，设计 RowKey 和列族。

HBase 表设计：
    表名：iot_machine_status
    RowKey：machine_id#date
    列族 metric：temperature, vibration, energy, pressure
    列族 health：score, level, anomaly_count
    列族 network：latency, packet_loss
"""

import logging
import json
import os

logger = logging.getLogger(__name__)


class HBaseSink:
    """HBase 数据写入器"""

    # HBase 表定义
    TABLE_DEFINITIONS = {
        "iot_machine_status": {
            "column_families": ["metric", "health", "network"],
            "description": "设备运行状态表",
            "row_key": "machine_id#date",
        },
        "iot_anomaly_records": {
            "column_families": ["sensor", "context"],
            "description": "异常记录表",
            "row_key": "machine_id#timestamp",
        },
        "iot_line_daily_stats": {
            "column_families": ["production", "quality"],
            "description": "产线日统计表",
            "row_key": "production_line#date",
        }
    }

    def __init__(self, host: str = "hbase-master", port: int = 9090):
        """
        Args:
            host: HBase Thrift 主机
            port: HBase Thrift 端口
        """
        self.host = host
        self.port = port
        self.connection = None

    def _connect(self):
        """连接 HBase（使用 happybase）"""
        try:
            import happybase
            self.connection = happybase.Connection(
                host=self.host,
                port=self.port,
                timeout=10000
            )
            logger.info(f"已连接 HBase: {self.host}:{self.port}")
        except ImportError:
            logger.warning("happybase 未安装，HBase 写入将模拟执行")
        except Exception as e:
            logger.warning(f"连接 HBase 失败: {e}，将模拟执行")

    def ensure_tables(self):
        """确保表存在"""
        if not self.connection:
            self._connect()
            if not self.connection:
                return

        for table_name, definition in self.TABLE_DEFINITIONS.items():
            try:
                if table_name.encode() not in self.connection.tables():
                    families = {cf: dict() for cf in definition["column_families"]}
                    self.connection.create_table(table_name, families)
                    logger.info(f"创建表 {table_name}")
                else:
                    logger.info(f"表 {table_name} 已存在")
            except Exception as e:
                logger.warning(f"操作表 {table_name} 失败: {e}")

    def put_record(self, table_name: str, row_key: str, data: dict):
        """
        写入单条记录

        Args:
            table_name: 表名
            row_key: RowKey
            data: {列族:列名: 值} 格式数据
        """
        if not self.connection:
            return

        try:
            table = self.connection.table(table_name)
            table.put(row_key, data)
        except Exception as e:
            logger.error(f"HBase 写入失败: {e}")

    def close(self):
        """关闭连接"""
        if self.connection:
            self.connection.close()
            logger.info("HBase 连接已关闭")

    def print_design(self):
        """打印 HBase 表设计"""
        print("\n📋 HBase 表设计:")
        print("=" * 60)

        print("\n表 1: iot_machine_status")
        print("  RowKey: machine_id#date (如 M001#2024-01-05)")
        print("  列族 metric:")
        print("    metric:temperature     — 平均温度")
        print("    metric:vibration       — 平均振动")
        print("    metric:energy          — 平均能耗")
        print("    metric:pressure        — 平均压力")
        print("  列族 health:")
        print("    health:score           — 健康评分")
        print("    health:level           — 健康等级")
        print("    health:anomaly_count   — 异常次数")
        print("  列族 network:")
        print("    network:latency        — 平均延迟")
        print("    network:packet_loss    — 丢包率")

        print("\n表 2: iot_anomaly_records")
        print("  RowKey: machine_id#timestamp")
        print("  列族 sensor:")
        print("    sensor:temperature")
        print("    sensor:vibration")
        print("    sensor:energy")
        print("  列族 context:")
        print("    context:reason")
        print("    context:production_line")

        print("\n表 3: iot_line_daily_stats")
        print("  RowKey: production_line#date")
        print("  列族 production:")
        print("    production:total_output")
        print("    production:total_energy")
        print("  列族 quality:")
        print("    quality:avg_score")
        print("    quality:defect_rate")


def main():
    """主入口"""
    sink = HBaseSink()
    sink.print_design()

    print("\n运行方式: python hbase_sink.py")
    print("需要先启动 HBase 容器 (docker-compose up -d hbase-master)")


if __name__ == "__main__":
    main()
