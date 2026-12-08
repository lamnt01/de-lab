"""GĐ4a: thời tiết hiện tại của 10 thành phố -> Kafka topic `weather.current`.

Nguồn: Open-Meteo Forecast API, tham số `current=` (giá trị cập nhật 15 phút/lần).
1 lượt gọi lấy cả 10 thành phố: truyền latitude/longitude dạng "a,b,c,..." -> API trả về
LIST 10 phần tử, đúng thứ tự tọa độ đã gửi.

Message (value, JSON) — 1 thành phố 1 message, key = slug thành phố:
    {
      "city": "hanoi",
      "event_time": "2026-12-07T03:00:00Z",   # thời điểm đo (current.time, giờ GMT)
      "temperature": 21.4,                    # °C
      "humidity": 78,                         # %
      "precipitation": 0.0,                   # mm trong 15 phút trước event_time
      "wind_speed": 9.7,                      # km/h
      "wind_gusts": 22.3,                     # km/h
      "weather_code": 3,                      # mã WMO
      "ingested_at": "2026-12-07T03:07:12Z"   # lúc producer gửi
    }

Vì sao key = slug? Kafka chia message vào partition theo hash(key) -> mọi message của 1 thành phố
luôn vào cùng 1 partition -> giữ đúng thứ tự thời gian trong từng thành phố.

Chạy (terminal Codespace, cần --profile kafka):
    python -u kafka/weather_producer.py                  # dữ liệu thật, 15 phút/lần
    python -u kafka/weather_producer.py --demo           # 5 giây/lần, chèn giá trị cực đoan để test cảnh báo
    python -u kafka/weather_producer.py --once           # gửi 1 lượt rồi thoát (kiểm tra nhanh)
"""

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from kafka import KafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
from cities import CITIES

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_gusts_10m",
    "weather_code",
]
TOPIC = "weather.current"
# listener EXTERNAL cho client chạy ngoài Docker (terminal Codespace)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TIMEOUT_SECONDS = 30

REAL_INTERVAL_SECONDS = 15 * 60
DEMO_INTERVAL_SECONDS = 5


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: UP017


def fetch_current() -> list[dict]:
    """Gọi Forecast API 1 lần cho cả 10 thành phố, trả về list 10 phần tử (thứ tự = CITIES)."""
    # TODO 1:
    #   - params:
    #       latitude  = các lat của CITIES nối bằng dấu phẩy (gợi ý: ",".join(str(c["lat"]) for c in CITIES))
    #       longitude = tương tự với lon
    #       current   = CURRENT_VARS nối bằng dấu phẩy
    #       timezone  = "GMT"   (current.time trả về giờ GMT, dạng "2026-12-07T03:00", KHÔNG có "Z")
    #   - requests.get(FORECAST_URL, params=..., timeout=TIMEOUT_SECONDS), raise_for_status()
    #   - trả về response.json()  (là list vì gửi nhiều tọa độ)
    params = {
        "latitude": ",".join(str(c["lat"]) for c in CITIES),
        "longitude": ",".join(str(c["lon"]) for c in CITIES),
        "current": ",".join(CURRENT_VARS),
        "timezone": "GMT",
    }

    response = requests.get(FORECAST_URL, params=params, timeout=TIMEOUT_SECONDS)

    response.raise_for_status()

    return response.json()


def to_messages(data: list[dict]) -> list[dict]:
    """List kết quả API -> list message theo format ở docstring đầu file."""
    # TODO 2:
    #   - for city, item in zip(CITIES, data): mỗi thành phố 1 dict message
    #   - city = city["slug"], còn lại lấy từ item["current"] (đổi tên trường):
    #       temperature_2m -> temperature, relative_humidity_2m -> humidity, precipitation -> precipitation,
    #       wind_speed_10m -> wind_speed, wind_gusts_10m -> wind_gusts, weather_code -> weather_code
    #   - event_time = current["time"] + ":00Z"  (ISO-8601 có giây + Z = UTC)
    #   - ingested_at = utc_now_iso()
    messages = []
    for city, item in zip(CITIES, data):
        cur = item["current"]
        messages.append(
            {
                "city": city["slug"],
                "event_time": cur["time"] + ":00Z",
                "temperature": cur["temperature_2m"],
                "humidity": cur["relative_humidity_2m"],
                "precipitation": cur["precipitation"],
                "wind_speed": cur["wind_speed_10m"],
                "wind_gusts": cur["wind_gusts_10m"],
                "weather_code": cur["weather_code"],
                "ingested_at": utc_now_iso(),
            }
        )
    return messages


def demo_tweak(msg: dict) -> dict:
    """Chế độ --demo: event_time = lúc gửi (để window chạy theo giây), thỉnh thoảng chèn giá trị cực đoan.

    Tháng 12 hiếm khi có nắng nóng/mưa to thật, nên phải "bơm" để thấy cảnh báo.
    ~5% message bị lùi event_time 1 giờ -> tới trễ, phải bị watermark bỏ qua (kiểm tra watermark).
    """
    msg = dict(msg)
    msg["event_time"] = msg["ingested_at"] = utc_now_iso()
    roll = random.random()
    if roll < 0.05:
        msg["temperature"] = round(random.uniform(35.5, 39.0), 1)
    elif roll < 0.10:
        msg["precipitation"] = round(random.uniform(30.0, 60.0), 1)
    elif roll < 0.15:
        msg["wind_gusts"] = round(random.uniform(62.0, 90.0), 1)
    elif roll < 0.20:
        late = datetime.now(timezone.utc) - timedelta(hours=1)  # noqa: UP017
        msg["event_time"] = late.strftime("%Y-%m-%dT%H:%M:%SZ")
        # Spark không đọc trường này (không có trong SCHEMA), chỉ để dễ nhận ra khi xem topic
        msg["late_demo"] = True
    return msg


def send_all(producer: KafkaProducer, messages: list[dict]) -> None:
    # TODO 3:
    #   - mỗi message: producer.send(TOPIC, key=msg["city"], value=msg)
    #     (key_serializer / value_serializer đã khai báo khi tạo producer -> truyền str / dict là được)
    #   - xong vòng lặp: producer.flush()  (send() chỉ đưa vào buffer, flush() mới chờ broker nhận hết)
    for message in messages:
        producer.send(TOPIC, key=message["city"], value=message)

    producer.flush()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Open-Meteo current -> Kafka weather.current"
    )
    p.add_argument(
        "--demo",
        action="store_true",
        help="5 giây/lần, chèn giá trị cực đoan + message trễ",
    )
    p.add_argument("--once", action="store_true", help="gửi 1 lượt rồi thoát")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    interval = DEMO_INTERVAL_SECONDS if args.demo else REAL_INTERVAL_SECONDS
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",  # broker ghi xong mới báo thành công
    )
    print(
        f"Gửi tới {BOOTSTRAP} topic {TOPIC}, {interval}s/lần{' (demo)' if args.demo else ''}. Ctrl+C để dừng"
    )

    # Demo gửi 5 giây/lần nhưng không gọi API 5 giây/lần: lấy dữ liệu thật 1 lần, gọi lại sau 15 phút
    cached: list[dict] = []
    last_fetch = 0.0
    try:
        while True:
            if not cached or time.time() - last_fetch >= REAL_INTERVAL_SECONDS:
                try:
                    cached = to_messages(fetch_current())
                    last_fetch = time.time()
                except requests.exceptions.RequestException as e:
                    print(f"Lỗi gọi API: {e} -> thử lại lượt sau")
            if cached:
                messages = [demo_tweak(m) for m in cached] if args.demo else cached
                send_all(producer, messages)
                print(
                    f"{utc_now_iso()} đã gửi {len(messages)} message, vd: {messages[0]}"
                )
            if args.once:
                break
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
