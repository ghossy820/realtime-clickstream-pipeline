import json
import logging
from typing import Tuple, Dict, Any

import clickhouse_connect
from bytewax.dataflow import Dataflow
import bytewax.operators as op
from bytewax.connectors.kafka import KafkaSource, KafkaSourceMessage
from bytewax.outputs import DynamicSink, StatelessSinkPartition

# ==========================================
# 1. CẤU HÌNH HỆ THỐNG
# ==========================================
logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(levelname)-8s | %(message)s')
logger = logging.getLogger("BytewaxFlow")

BROKERS = ["localhost:9092"]
TOPIC = "clickstream_events"

CLICKHOUSE_CONFIG = {
    'host': 'localhost',
    'port': 8123,
    'username': 'admin',
    'password': 'admin',
    'database': 'ecommerce'
}

# ==========================================
# 2. KHỞI TẠO LUỒNG DỮ LIỆU (DATAFLOW)
# ==========================================
flow = Dataflow("clickstream_processor")

# ==========================================
# 3. XÂY DỰNG CUSTOM SINK CHO CLICKHOUSE
# ==========================================
class CLickHousePartition(StatelessSinkPartition):
    """Lớp đảm nhiệm việc mở kết nối và ghi dữ liệu theo lô vào ClickHouse"""
    def __init__(self):
        # Mở kết nối khi Worker bắt đầu chạy
        self.client = clickhouse_connect.get_client(**CLICKHOUSE_CONFIG)
        logger.info("✅ Đã kết nối ClickHouse Sink.")

    def write_batch(self, items: list[Tuple[str, Dict[str, Any]]]):
        """Hàm này được Bytewax tự động gọi để ghi một lô dữ liệu"""
        if not items:
            return

        rows = []
        for key, data in items:
            # Sắp xếp dữ liệu đúng thứ tự các cột trong bảng ClickHouse
            rows.append([
                data.get('user_id', ''),
                data.get('session_id', ''),
                data.get('event_time', 0),
                data.get('event_type', ''),
                data.get('product_id', ''),
                data.get('platform', '')
            ])

        try:
            self.client.insert(
                'clickstream',
                rows,
                column_names=['user_id', 'session_id', 'event_time', 'event_type', 'product_id', 'platform']
            )
            logger.info(f"💾 Đã ghi thành công lô {len(rows)} sự kiện vào ClickHouse.")
        except Exception as e:
            logger.error(f"❌ Lỗi ghi ClickHouse: {e}")

    def close(self):
        self.client.close()

class ClickHouseSink(DynamicSink):
    """Định tuyến Sink cho Bytewax"""
    def build(self, step_id: str, worker_index: int, worker_count: int):
        return CLickHousePartition()

# ==========================================
# 4. CÁC HÀM XỬ LÝ (TRANSFORMATIONS)
# ==========================================
def decode_message(msg: KafkaSourceMessage) -> Tuple[str, Dict[str, Any]]:
    """
    Giải mã dữ liệu byte từ Kafka/Redpanda thành JSON.
    Trả về định dạng (key, value) - yêu cầu bắt buộc của Bytewax để xử lý Stateful.
    """
    try:
        data = json.loads(msg.value.decode('utf-8'))

        # Lấy user_id làm Key để phân cụm dữ liệu theo từng người dùng
        user_id = data.get("user_id", "unknown")
        return (user_id, data)
    except Exception as e:
        logger.error(f"Lỗi parse JSON: {e}")
        return("error", {})

def filter_invalid_events(item: Tuple[str, Dict[str, Any]]) -> bool:
    """Lọc bỏ các thông điệp bị lỗi parse."""
    key, data = item
    return key != "error" and len(data) > 0

# ==========================================
# 4. XÂY DỰNG PIPELINE (THE DAG)
# ==========================================
# Bước A: Đọc dữ liệu từ Redpanda
stream = op.input("read_redpanda", flow, KafkaSource(BROKERS, [TOPIC]))

# Bước B: Giải mã Byte -> JSON
parsed_stream = op.map("decode_json", stream, decode_message)

# Bước C: Lọc dữ liệu rác/lỗi
clean_stream = op.filter("filter_valid", parsed_stream, filter_invalid_events)

# Bước D: Tạm thời in ra màn hình để kiểm tra (Sink to Console)
op.output("sink_to_clikhouse", clean_stream, ClickHouseSink())
