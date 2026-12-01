"""Giai đoạn 1: tải dữ liệu thời tiết lịch sử theo giờ từ Open-Meteo về landing zone.

Mỗi lần gọi API = 1 thành phố x 1 năm, lưu nguyên response JSON (không chỉnh sửa) vào:
    data/landing/weather_history/city=<slug>/year=<yyyy>/data.json

Chạy (trong Codespace, thư mục gốc repo):
    python ingest/fetch_history.py --cities hanoi --start-year 2024 --end-year 2024   # thử 1 file
    # toàn bộ 10 x 21 năm
    python ingest/fetch_history.py

Sau đó đẩy lên HDFS bronze bằng ingest/load_bronze.sh.

GĐ3 – chế độ theo ngày (DAG weather_daily gọi, D = ds - 7 vì ERA5 trễ ~6 ngày):
    python ingest/fetch_history.py --date 2026-11-24
    -> data/landing/weather_daily/city=<slug>/date=<yyyy-mm-dd>/data.json  (10 file, 10 lượt gọi)
"""

import argparse
import json
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent))
from cities import CITIES

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

# Giữ <= 10 biến: quá 10 biến thì mỗi request bị tính thêm lượt gọi
HOURLY_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "weather_code",
    "cloud_cover",
    "wind_speed_10m",
    "wind_gusts_10m",
]

# Bronze giữ giờ UTC đúng như nguồn; chuyển sang Asia/Ho_Chi_Minh ở bước silver (GĐ2)
TIMEZONE = "GMT"

# Giới hạn gói miễn phí: 600 lượt/phút, 5.000 lượt/giờ, 10.000 lượt/ngày.
# Request dài hơn 2 tuần bị tính nhiều lượt: 1 năm ~ 52 tuần / 2 = ~26 lượt.
# 5.000 / 26 ~ 190 request/giờ  ->  nghỉ ~20 giây giữa 2 request để không vượt giới hạn giờ.
SLEEP_SECONDS = 20

MAX_RETRIES = 3
TIMEOUT_SECONDS = 60
DEFAULT_OUT = (
    Path(__file__).resolve().parent.parent / "data" / "landing" / "weather_history"
)
DAILY_OUT = DEFAULT_OUT.parent / "weather_daily"
DAILY_SLEEP_SECONDS = 1  # chế độ --date: mỗi request chỉ 1 lượt gọi -> nghỉ ngắn là đủ


def build_params(city: dict, start: date, end: date) -> dict:
    """Tham số query cho 1 thành phố trong khoảng ngày [start, end]."""
    # GĐ3 – TODO 7a: đổi chữ ký thành build_params(city, start: date, end: date)
    #   start_date/end_date = start.isoformat(), end.isoformat()  (sửa cả docstring)
    #   Câu hỏi tự kiểm tra: vì sao sửa hàm cũ cho tổng quát hơn là copy ra hàm mới cho chế độ ngày?
    # TODO 1: trả về dict gồm latitude, longitude, start_date, end_date, hourly, timezone
    #   - start_date/end_date dạng "YYYY-MM-DD"
    #   - hourly: Open-Meteo nhận chuỗi các biến nối bằng dấu phẩy (gợi ý: ",".join(...))
    return {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": HOURLY_VARS,
        "timezone": TIMEZONE,
        "models": "era5_seamless",
    }


def fetch_range(city: dict, start: date, end: date) -> dict:
    """Gọi Archive API, trả về response JSON dạng dict. Tự thử lại khi lỗi tạm thời."""
    # GĐ3 – TODO 7b: đổi thành fetch_range(city, start: date, end: date)
    #   - gọi build_params(city, start, end)
    #   - dòng print "Thử lần..." và RuntimeError: in khoảng ngày (start → end) thay cho year
    #   - main() chế độ năm: fetch_range(city, date(year, 1, 1), date(year, 12, 31))
    # TODO 2: gọi requests.get(ARCHIVE_URL, params=build_params(...), timeout=TIMEOUT_SECONDS)
    # TODO 3: thử lại tối đa MAX_RETRIES lần khi:
    #   - lỗi mạng (requests.exceptions.ConnectionError, Timeout)
    #   - status 429 (vượt giới hạn) hoặc 5xx (lỗi phía server)
    #   Chờ tăng dần giữa các lần: time.sleep(2 ** attempt * 5) -> 5s, 10s, 20s
    #   Status 400 (tham số sai) thì KHÔNG thử lại: lỗi do mình, thử lại vẫn sai -> raise luôn
    #   Gợi ý: response.status_code, response.raise_for_status(), response.json()
    # Câu hỏi tự trả lời: vì sao chờ tăng dần thay vì chờ cố định?

    for attempt in range(MAX_RETRIES):
        try:
            print(
                f"Thử lần {attempt + 1}/{MAX_RETRIES}: {city['name']} {start} - {end}"
            )
            response = requests.get(
                ARCHIVE_URL,
                params=build_params(city, start, end),
                timeout=TIMEOUT_SECONDS,
            )
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            print(f"Lỗi kết nối: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(2**attempt * 5)
        else:
            if response.status_code == 429 or response.status_code >= 500:
                print(f"Lỗi phía server / vượt giới hạn: HTTP {response.status_code}")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(2**attempt * 5)
            else:
                response.raise_for_status()
                data = response.json()
                return data

    raise RuntimeError(
        f"Thất bại sau {MAX_RETRIES} lần thử: {city['name']} {start} - {end}"
    )


def output_path(out_dir: Path, city: dict, year: int) -> Path:
    """Đường dẫn file kiểu partition Hive: <out_dir>/city=<slug>/year=<yyyy>/data.json"""
    # TODO 4: dựng Path theo đúng mẫu trên (gợi ý: toán tử / của pathlib)
    # Câu hỏi tự trả lời: vì sao đặt tên thư mục dạng "city=hanoi" thay vì "hanoi"?

    return out_dir / f"city={city['slug']}" / f"year={year}" / "data.json"


def daily_output_path(out_dir: Path, city: dict, day: date) -> Path:
    """<out_dir>/city=<slug>/date=<yyyy-mm-dd>/data.json"""
    # GĐ3 – TODO 8: giống output_path nhưng partition theo date (day.isoformat())

    return out_dir / f"city={city['slug']}" / f"date={day}" / "data.json"


def fetch_daily(
    day: date, cities: list[dict], out_dir: Path, force: bool
) -> tuple[int, int, int]:
    """Tải 1 ngày giờ VN cho các thành phố; trả về (done, skipped, failed).

    Ngày D giờ VN = 17:00 UTC (D-1) -> 16:59 UTC D, nằm trên 2 ngày UTC
    -> gọi API cho khoảng [D-1, D] (48 giờ GMT); silver sẽ lọc date_local = D.
    """
    # GĐ3 – TODO 9: giống vòng lặp TODO 6 nhưng:
    #   - path = daily_output_path(out_dir, city, day)
    #   - gọi fetch_range(city, day - timedelta(days=1), day)
    #   - log: city, ngày, số dòng (phải là 48)
    #   - nghỉ DAILY_SLEEP_SECONDS thay vì SLEEP_SECONDS
    #   - cuối hàm: return done, skipped, failed
    #   Câu hỏi tự kiểm tra: nếu chỉ gọi API cho đúng ngày D (24 giờ GMT) thì silver thiếu những giờ nào?
    done = skipped = failed = 0
    for city in cities:
        path = daily_output_path(out_dir, city, day)
        if not force and path.exists():
            skipped += 1
        else:
            try:
                data = fetch_range(city, day - timedelta(days=1), day)
            except (RuntimeError, requests.exceptions.RequestException) as e:
                print(e)
                failed += 1
            else:
                save_json(data, path)
                print(f"{city['name']} {day} số dòng: {len(data['hourly']['time'])}")
                done += 1
            finally:
                time.sleep(DAILY_SLEEP_SECONDS)

    return done, skipped, failed


def save_json(data: dict, path: Path) -> None:
    """Ghi JSON an toàn: không để lại file dở dang nếu chương trình chết giữa chừng."""
    # TODO 5:
    #   - tạo thư mục cha: path.parent.mkdir(parents=True, exist_ok=True)
    #   - ghi ra file tạm cùng thư mục (vd. path.with_suffix(".json.tmp")),
    #     ghi xong mới đổi tên sang path (gợi ý: Path.replace)
    #   - json.dump(..., ensure_ascii=False)
    # Câu hỏi tự trả lời: nếu ghi thẳng vào path mà bị Ctrl+C giữa chừng thì lần chạy sau sẽ sao?
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)

    tmp.replace(path)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Tải dữ liệu thời tiết lịch sử từ Open-Meteo"
    )
    p.add_argument("--cities", nargs="*", help="slug thành phố, bỏ trống = cả 10")
    p.add_argument("--start-year", type=int, default=2005)
    p.add_argument("--end-year", type=int, default=2025)
    p.add_argument("--out", type=Path, default=DEFAULT_OUT)
    p.add_argument("--force", action="store_true", help="tải lại cả file đã có")
    p.add_argument(
        "--date",
        type=date.fromisoformat,
        help="chế độ theo ngày (YYYY-MM-DD, giờ VN): bỏ qua --start-year/--end-year/--out",
    )
    return p.parse_args()


def main() -> None:
    args = parse_args()
    cities = [c for c in CITIES if not args.cities or c["slug"] in args.cities]

    if args.date:
        done, skipped, failed = fetch_daily(args.date, cities, DAILY_OUT, args.force)
        print(f"Xong {args.date}: tải {done}, bỏ qua {skipped}, lỗi {failed}")
        if failed:
            sys.exit(1)
        return
    years = range(args.start_year, args.end_year + 1)
    print(
        f"{len(cities)} thành phố x {len(years)} năm = {len(cities) * len(years)} request"
    )

    done = skipped = failed = 0
    # TODO 6: lặp qua từng thành phố, từng năm:
    #   - path = output_path(...)
    #   - file đã tồn tại và không có --force -> bỏ qua (skipped += 1), KHÔNG gọi API, KHÔNG sleep
    #   - ngược lại: fetch_range -> save_json -> in ra 1 dòng log (city, year, số dòng = len(data["hourly"]["time"]))
    #   - 1 request lỗi (đã hết lượt thử) thì in lỗi, failed += 1 rồi chạy tiếp, không dừng cả chương trình
    #   - sau mỗi lần GỌI API (kể cả lỗi) thì time.sleep(SLEEP_SECONDS)
    # Câu hỏi tự trả lời: nhờ bước "bỏ qua file đã có", chạy lại script nhiều lần có bị trùng dữ liệu không?

    for city in cities:
        for year in years:
            path = output_path(args.out, city, year)
            if not args.force and path.exists():
                skipped += 1
            else:
                try:
                    data = fetch_range(city, date(year, 1, 1), date(year, 12, 31))
                except (RuntimeError, requests.exceptions.RequestException) as e:
                    print(e)
                    failed += 1
                else:
                    save_json(data, path)
                    print(
                        f"{city['name']} {year} số dòng: {len(data['hourly']['time'])}"
                    )
                    done += 1
                finally:
                    time.sleep(SLEEP_SECONDS)

    print(f"Xong: tải {done}, bỏ qua {skipped}, lỗi {failed}")
    if failed:
        sys.exit(1)  # để Airflow (GĐ3) biết task thất bại


if __name__ == "__main__":
    main()
