"""GĐ3: đẩy file từ landing zone lên HDFS bronze qua WebHDFS (REST API của HDFS).

Vì sao không dùng load_bronze.sh? Script đó gọi `docker exec namenode hdfs dfs -put`, mà container
Airflow không có Docker -> Airflow chỉ gọi được HDFS qua mạng: WebHDFS (HTTP, cổng 9870).

Giữ nguyên cấu trúc thư mục con (partition kiểu Hive) từ --src sang --dst:
    data/landing/weather_daily/city=hanoi/date=2026-11-24/data.json
 -> /lake/bronze/weather_daily/city=hanoi/date=2026-11-24/data.json

Chạy trong container airflow, hoặc ngay terminal Codespace sau khi map tên host
(cổng 9870, 9864 đã publish ra máy; datanode trả Location dạng http://datanode:9864/...):
    echo "127.0.0.1 namenode datanode" | sudo tee -a /etc/hosts
Ví dụ:
    python ingest/hdfs_upload.py --src data/landing/weather_daily --dst /lake/bronze/weather_daily \
        --pattern "city=*/date=2026-11-24/data.json"
    python ingest/hdfs_upload.py --src data/landing/weather_history --dst /lake/bronze/weather_history \
        --pattern "city=*/year=2010/data.json"

Ghi 1 file qua WebHDFS gồm 2 bước (namenode chỉ giữ metadata, dữ liệu nằm ở datanode):
    1) PUT http://namenode:9870/webhdfs/v1/<path>?op=CREATE&overwrite=true&user.name=hadoop
       -> namenode KHÔNG nhận dữ liệu, trả 307 Temporary Redirect, header Location = địa chỉ datanode
    2) PUT <Location> với body = nội dung file -> datanode ghi block, trả 201 Created
"""

import argparse
import os
import sys
from pathlib import Path

import requests

# Trong mạng docker compose, "namenode"/"datanode" là tên host của container.
# Cho phép ghi đè bằng biến môi trường để thử từ nơi khác.
WEBHDFS = os.environ.get("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
# dfs.permissions.enabled=false (hadoop.env) -> không cần xác thực, chỉ khai tên user
HDFS_USER = "hadoop"
TIMEOUT_SECONDS = 60


def upload_file(local: Path, hdfs_path: str) -> None:
    """Ghi 1 file local lên hdfs_path (ghi đè nếu đã có). Lỗi thì raise."""
    # TODO 1: 2 bước như docstring đầu file
    #   - params = {"op": "CREATE", "overwrite": "true", "user.name": HDFS_USER}
    #   - bước 1: requests.put(f"{WEBHDFS}{hdfs_path}", params=params,
    #                          allow_redirects=False, timeout=TIMEOUT_SECONDS)
    #       allow_redirects=False: requests mặc định tự đi theo redirect nhưng KHÔNG gửi lại body
    #       -> phải tự lấy Location rồi PUT dữ liệu ở bước 2
    #       status phải là 307, không thì raise_for_status() / raise RuntimeError
    #   - bước 2: mở file chế độ "rb", requests.put(location, data=f, timeout=...)
    #       status phải là 201 (dùng raise_for_status() rồi kiểm tra thêm == 201)
    #   Gợi ý: response.headers["Location"]
    params = {"op": "CREATE", "overwrite": "true", "user.name": HDFS_USER}
    response = requests.put(
        f"{WEBHDFS}{hdfs_path}",
        params=params,
        allow_redirects=False,
        timeout=TIMEOUT_SECONDS,
    )

    if response.status_code != 307:
        raise RuntimeError(
            f"namenode không trả 307 cho {hdfs_path}: HTTP {response.status_code} {response.text}"
        )

    location = response.headers["Location"]
    with open(local, "rb") as f:
        response = requests.put(location, data=f, timeout=TIMEOUT_SECONDS)

    if response.status_code != 201:
        raise RuntimeError(
            f"datanode không trả 201 cho {hdfs_path}: HTTP {response.status_code} {response.text}"
        )


def hdfs_file_size(hdfs_path: str) -> int:
    """Kích thước (byte) của file trên HDFS, để so với file local sau khi upload."""
    # TODO 2: GET f"{WEBHDFS}{hdfs_path}" với params {"op": "GETFILESTATUS", "user.name": HDFS_USER}
    #   response.json() có dạng {"FileStatus": {"length": 3502, "type": "FILE", ...}}
    #   -> trả về length (int). Lỗi HTTP (vd 404 không có file) thì raise_for_status()

    params = {"op": "GETFILESTATUS", "user.name": HDFS_USER}
    response = requests.get(
        f"{WEBHDFS}{hdfs_path}",
        params=params,
        timeout=TIMEOUT_SECONDS,
    )

    response.raise_for_status()

    data = response.json()
    return data["FileStatus"]["length"]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Đẩy file landing lên HDFS qua WebHDFS")
    p.add_argument("--src", type=Path, required=True, help="thư mục gốc landing")
    p.add_argument(
        "--dst",
        required=True,
        help="thư mục gốc trên HDFS, vd /lake/bronze/weather_daily",
    )
    p.add_argument("--pattern", default="**/data.json", help="glob tính từ --src")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    files = sorted(args.src.glob(args.pattern))
    print(f"{len(files)} file khớp {args.src}/{args.pattern}")

    # TODO 3:
    #   - không có file nào -> in lỗi và sys.exit(1)
    #     (DAG chạy upload mà không có gì để đẩy = bước fetch trước đó có vấn đề, không được "xanh" âm thầm)
    #   - với mỗi file:
    #       rel = file.relative_to(args.src).as_posix()   # "city=hanoi/date=2026-11-24/data.json"
    #       hdfs_path = f"{args.dst}/{rel}"
    #       upload_file(...) rồi so hdfs_file_size(...) với file.stat().st_size
    #       khác nhau -> coi là lỗi
    #   - 1 file lỗi (exception hoặc lệch kích thước): in lỗi, failed += 1, chạy tiếp file khác
    #   - cuối cùng in "Xong: đẩy X, lỗi Y" và sys.exit(1) nếu có lỗi (để Airflow đánh dấu task fail)
    #   Gợi ý: as_posix() để đường dẫn HDFS luôn dùng "/" kể cả khi chạy trên Windows

    failed = success = 0

    if not files:
        print("Không có file nào")
        sys.exit(1)
    for file in files:
        rel = file.relative_to(args.src).as_posix()
        hdfs_path = f"{args.dst}/{rel}"
        try:
            upload_file(file, hdfs_path)

            local_size = file.stat().st_size
            remote_size = hdfs_file_size(hdfs_path)

            if remote_size != local_size:
                print(
                    f"Lệch kích thước {file}: local {local_size} B, HDFS {remote_size} B"
                )
                failed += 1
            else:
                success += 1
        except (RuntimeError, requests.exceptions.RequestException) as e:
            print(f"Lỗi {file}: {e}")
            failed += 1

    print(f"Xong: đẩy {success}, lỗi {failed}")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
