import json
import time
import random
import logging
from typing import Dict, Any

import requests
from faker import Faker
from confluent_kafka import Producer

# ==========================================
# 1. CẤU HÌNH (CONFIGURATIONS)
# ==========================================
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'clickstream-generator'
}
TOPIC_NAME = 'clickstream_events'

TELEGRAM_CONFIG = {
    'token': "8619478532:AAHdfdJcSm3pJyDd0jnGz4-gWV5IhN0qapw",
    'chat_id': "5400930809"
}

EVENT_TYPES = ['view_item', 'add_to_cart', 'checkout', 'purchase']
EVENT_WEIGHTS = [0.6, 0.2, 0.1, 0.1]

# ==========================================
# 2. THIẾT LẬP LOGGING
# ==========================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("DataGenerator")
fake = Faker()

# ==========================================
# 3. CÁC HÀM TIỆN ÍCH (UTILITIES)
# ==========================================

def send_telegram_alert(message: str) -> None:
    """Gửi cảnh báo đến Telegram khi có lỗi nghiêm trọng."""
    token = TELEGRAM_CONFIG['token']
    chat_id = TELEGRAM_CONFIG['chat_id']
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    
    payload = {
        "chat_id": chat_id,
        "text": f"⚠️ *[CLICKSTREAM ALERT]*\n\n{message}",
        "parse_mode": "Markdown"
    }
    
    try:
        response = requests.post(url, json=payload, timeout=10)
        response.raise_for_status()
    except Exception as e:
        logger.error(f"Thất bại khi gửi Telegram Alert: {e}")

def delivery_report(err, msg) -> None:
    """Callback xác nhận trạng thái gửi tin nhắn đến Kafka."""
    if err is not None:
        logger.error(f"Gửi dữ liệu thất bại: {err}")
    else:
        # Debug log để không làm rối màn hình console khi chạy thật
        logger.info(f"Đã đẩy sự kiện: {msg.topic()} [{msg.partition()}]")

def generate_clickstream_event() -> Dict[str, Any]:
    """Sinh dữ liệu giả lập cho một sự kiện clickstream."""
    return {
        "user_id": fake.uuid4(),
        "session_id": fake.uuid4(),
        "event_time": int(time.time() * 1000),
        "event_type": random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0],
        "product_id": fake.ean13(),
        "platform": random.choice(["web", "mobile", "app"])
    }

# ==========================================
# 4. LUỒNG CHÍNH (MAIN EXECUTION)
# ==========================================

def run_generator():
    """Khởi tạo producer và chạy vòng lặp sinh dữ liệu."""
    try:
        producer = Producer(KAFKA_CONFIG)
        logger.info("✅ Kết nối thành công tới Redpanda Broker.")
    except Exception as e:
        error_msg = f"Lỗi kết nối Redpanda: {e}"
        logger.critical(error_msg)
        send_telegram_alert(error_msg)
        return

    logger.info("🚀 Đang khởi động luồng dữ liệu Clickstream...")
    
    try:
        while True:
            event = generate_clickstream_event()
            
            # Đẩy dữ liệu vào stream
            producer.produce(
                topic=TOPIC_NAME,
                key=event['user_id'],
                value=json.dumps(event),
                callback=delivery_report
            )
            producer.poll(0)

            # Test Alerting: Giả lập lỗi ngẫu nhiên (1%)
            if random.random() < 0.01:
                raise ValueError("Giả lập lỗi hệ thống đột ngột (Fail-fast test)!")

            time.sleep(random.uniform(0.1, 1.0))

    except KeyboardInterrupt:
        logger.warning("🛑 Dừng bởi người dùng (Ctrl+C).")
    except Exception as e:
        error_details = f"💥 *CRITICAL ERROR*: {str(e)}"
        logger.critical(error_details)
        send_telegram_alert(error_details)
    finally:
        logger.info("Đang flush dữ liệu...")
        producer.flush()
        logger.info("Hệ thống đã dừng an toàn.")

if __name__ == "__main__":
    run_generator()