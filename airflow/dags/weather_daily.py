"""GĐ3: nạp 1 ngày mới mỗi ngày (ngày D = ds - 7).

Vì sao D = ds - 7? ERA5 (models=era5_seamless) trễ ~6 ngày so với hôm nay.
Run có ds = 2026-11-25 chạy lúc 2026-11-26 00:00 UTC (hết khoảng ds mới chạy)
-> lấy D = 2026-11-18, cách lúc chạy 8 ngày, dư 2 ngày so với độ trễ ERA5.

Mỗi DAG run:
    fetch (10 thành phố, 10 lượt gọi) -> upload (landing/weather_daily -> HDFS bronze)
      -> bronze_to_silver --date D -> silver_to_gold --date D -> dq_checks -> report_daily --date D

Khác weather_backfill:
    - 1 task fetch cho cả 10 thành phố (chỉ ~10 lượt gọi, không cần chia nhỏ)
    - không cần depends_on_past: --date D chỉ đọc partition date=D (đã tải [D-1, D] giờ GMT),
      không phụ thuộc dữ liệu ngày trước

Giới hạn hiện tại: backfill dừng ở 2025-12-31, daily bắt đầu từ START_DATE
-> khoảng 2026-01-01 tới trước ngày D đầu tiên chưa có dữ liệu (lấp sau nếu cần).
"""

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from airflow import DAG

# Jinja: macros.ds_add(ds, -7) = ds lùi 7 ngày, dạng "YYYY-MM-DD"
DAY = "{{ macros.ds_add(ds, -7) }}"

INGEST = "/opt/ingest"
LANDING = "/opt/data/landing/weather_daily"
BRONZE = "/lake/bronze/weather_daily"

SPARK_CONF = {
    "spark.driver.host": "airflow-scheduler",
    # Codespace 8 GB: 2 executor x 1g làm RAM trống tụt < ~10% -> JVM bị SIGTERM (exit 143).
    # Dữ liệu 1 ngày chỉ 10 thành phố -> 1 executor 768m, driver 512m là đủ.
    "spark.cores.max": "1",
    "spark.driver.memory": "512m",
    "spark.executor.memory": "768m",
    "spark.executor.cores": "1",
}

# TODO 1: default_args và DAG
#   default_args: retries 2, retry_delay 10 phút (API hoặc mạng chập chờn thì thử lại sau)
#   with DAG(
#       dag_id="weather_daily",
#       schedule=...,                    # mỗi ngày 1 run
#       start_date=datetime(2026, 11, 25),  # run đầu: ds 2026-11-25 -> D 2026-11-18
#       catchup=...,                     # True: chạy bù các ngày từ start_date tới hôm nay (~1 tuần)
#       max_active_runs=...,             # 1: Spark trên 2-core chỉ chạy nổi 1 job mỗi lúc
#       default_args=default_args,
#       tags=["weather", "gd3"],
#   ) as dag:
#
#   (Không có end_date: DAG chạy mãi mỗi ngày)
default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="weather_daily",
    schedule="0 0 * * *",
    start_date=datetime(2026, 11, 25),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["weather", "gd3"],
) as dag:
    # TODO 2: fetch — 1 BashOperator, pool="open_meteo"
    #   python {INGEST}/fetch_history.py --date {DAY}
    #   (fetch_history tự ghi vào data/landing/weather_daily, = LANDING trong container)
    fetch = BashOperator(
        task_id="fetch",
        pool="open_meteo",
        bash_command=f"python -u {INGEST}/fetch_history.py --date {DAY}",
    )
    # TODO 3: upload — giống backfill nhưng đổi --src/--dst/--pattern sang partition date={DAY}
    upload = BashOperator(
        task_id="upload",
        bash_command=f'python -u {INGEST}/hdfs_upload.py --src {LANDING} --dst {BRONZE} --pattern "city=*/date={DAY}/data.json"',
    )
    # TODO 4: bronze_to_silver và silver_to_gold với application_args=["--date", DAY]

    silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        conn_id="spark_default",
        application="/opt/spark-jobs/bronze_to_silver.py",
        name="bronze_to_silver",
        conf=SPARK_CONF,
        application_args=["--date", DAY],
    )

    gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        conn_id="spark_default",
        application="/opt/spark-jobs/silver_to_gold.py",
        name="silver_to_gold",
        conf=SPARK_CONF,
        application_args=["--date", DAY],
    )

    # GĐ3e – TODO 6: task `report` chạy spark/jobs/report_daily.py --date DAY
    #   (SparkSubmitOperator giống 2 task trên), đặt sau gold: ... >> gold >> report
    #   Kết quả: data/reports/<DAY>.html trên máy

    report = SparkSubmitOperator(
        task_id="report",
        conn_id="spark_default",
        application="/opt/spark-jobs/report_daily.py",
        name="report",
        conf=SPARK_CONF,
        application_args=["--date", DAY],
    )

    # GĐ5 – TODO 7: task `dq` chạy spark/jobs/dq_checks.py (không cần --date: quét toàn bảng)
    #   - SparkSubmitOperator giống các task trên, bỏ application_args
    #   - retries=0: lỗi dữ liệu thì thử lại vẫn lỗi (khác lỗi mạng ở fetch)
    dq = SparkSubmitOperator(
        task_id="dq",
        conn_id="spark_default",
        application="/opt/spark-jobs/dq_checks.py",
        name="dq",
        retries=0,
        conf=SPARK_CONF,
    )

    # GĐ5 – TODO 8: đặt dq giữa gold và report
    #   dq fail (check ERROR) -> report không chạy (không phát báo cáo từ dữ liệu sai)

    fetch >> upload >> silver >> gold >> dq >> report
