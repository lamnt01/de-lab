"""GĐ3: nạp lại lịch sử 2005–2025 theo từng năm bằng catchup.

Mỗi DAG run = 1 năm (data_interval_start.year):
    fetch (10 task song song theo thành phố, xếp hàng qua pool open_meteo)
      -> upload (landing -> HDFS bronze qua WebHDFS)
      -> bronze_to_silver --year Y -> silver_to_gold --year Y

Vì sao theo năm mà không theo ngày? Open-Meteo tính 1 request 1 năm ~ 26 lượt gọi,
còn 7.670 request theo ngày = 7.670 lượt -> theo năm rẻ hơn ~30 lần và chỉ 21 DAG run.

Chạy lại 1 năm: Clear DAG run của năm đó trên UI. fetch bỏ qua file đã có,
upload ghi đè, silver/gold dùng MERGE -> chạy lại không sinh trùng (idempotent).
"""

import sys
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from airflow import DAG

# ./ingest được mount vào /opt/ingest (docker-compose.yml) -> lấy danh sách slug từ cities.py,
# không chép tay để khỏi lệch khi thêm thành phố
sys.path.insert(0, "/opt/ingest")
from cities import CITIES

SLUGS = [c["slug"] for c in CITIES]

# Jinja: Airflow thay chuỗi này bằng năm của DAG run lúc chạy (vd "2010"), không phải lúc parse file
YEAR = "{{ data_interval_start.year }}"

INGEST = "/opt/ingest"
LANDING = "/opt/data/landing/weather_history"
BRONZE = "/lake/bronze/weather_history"

SPARK_CONF = {
    # executor trên spark-worker phải kết nối ngược lại driver trong container này
    "spark.driver.host": "airflow-scheduler",
    # 1 executor thay vì 2: tránh hết RAM Codespace 8 GB (JVM bị SIGTERM, exit 143)
    "spark.cores.max": "1",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "1",
}

# TODO 1: default_args và tham số DAG
#   default_args = {
#       "retries": ...,            # 1 lần là đủ: fetch_history đã tự thử lại 3 lần bên trong
#       "retry_delay": timedelta(minutes=...),
#       "depends_on_past": ...,    # True: năm Y chỉ chạy khi năm Y-1 đã xanh.
#   }                              #   Vì sao cần? bronze_to_silver --year Y đọc cả file năm Y-1
#                                  #   (7 giờ đầu năm VN nằm ở file GMT năm Y-1)
#   with DAG(
#       dag_id="weather_backfill",
#       schedule=...,              # mỗi năm 1 run
#       start_date=datetime(...),  # run đầu tiên có data_interval_start = 2005-01-01
#       end_date=datetime(...),    # run cuối là năm 2025
#       catchup=...,               # True: tự tạo run cho mọi năm đã qua
#       max_active_runs=...,       # 1: chạy tuần tự từng năm (2-core, Open-Meteo giới hạn lượt/giờ)
#       default_args=default_args,
#       tags=["weather", "gd3"],
#   ) as dag:
default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": True,
}

with DAG(
    dag_id="weather_backfill",
    schedule="0 0 1 1 *",
    start_date=datetime(2005, 1, 1),
    end_date=datetime(2025, 12, 31),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["weather", "gd3"],
) as dag:
    # TODO 2: fetch — dynamic task mapping, 1 task cho mỗi thành phố
    #   fetch = BashOperator.partial(task_id="fetch", pool="open_meteo").expand(
    #       bash_command=[ ...1 lệnh cho mỗi slug trong SLUGS... ]
    #   )
    #   Lệnh: python {INGEST}/fetch_history.py --cities <slug> --start-year {YEAR} --end-year {YEAR}
    #   - Dùng f-string bình thường: {YEAR} chèn nguyên chuỗi Jinja vào, Airflow render sau
    #   - pool open_meteo có 1 slot -> 10 task nối đuôi nhau, không bắn 10 request cùng lúc
    #     (pool được tạo trong airflow-init, xem docker-compose.yml)

    fetch = BashOperator.partial(task_id="fetch", pool="open_meteo").expand(
        bash_command=[
            f"python -u {INGEST}/fetch_history.py --cities {slug} --start-year {YEAR} --end-year {YEAR}"
            for slug in SLUGS
        ]
    )
    # TODO 3: upload — BashOperator gọi hdfs_upload.py
    #   --src {LANDING} --dst {BRONZE} --pattern "city=*/year={YEAR}/data.json"
    #   (nhớ ngoặc kép quanh pattern: không có thì bash tự mở rộng dấu *)
    upload = BashOperator(
        task_id="upload",
        bash_command=f'python -u {INGEST}/hdfs_upload.py --src {LANDING} --dst {BRONZE} --pattern "city=*/year={YEAR}/data.json"',
    )

    # TODO 4: 2 task SparkSubmitOperator: bronze_to_silver và silver_to_gold
    #   - theo mẫu orders_etl.py: conn_id="spark_default", conf=SPARK_CONF
    #   - application="/opt/spark-jobs/<tên job>.py"
    #   - application_args=["--year", YEAR]   (application_args cũng được render Jinja)

    silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        conn_id="spark_default",
        application="/opt/spark-jobs/bronze_to_silver.py",
        name="bronze_to_silver",
        conf=SPARK_CONF,
        application_args=["--year", YEAR],
    )

    gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        conn_id="spark_default",
        application="/opt/spark-jobs/silver_to_gold.py",
        name="silver_to_gold",
        conf=SPARK_CONF,
        application_args=["--year", YEAR],
    )
    # TODO 5: thứ tự: fetch >> upload >> silver >> gold
    #   (fetch là mapped task: upload chờ CẢ 10 task fetch xong mới chạy)

    fetch >> upload >> silver >> gold
