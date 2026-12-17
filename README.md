# 🌦️ Vietnam Weather Data Pipeline

Pipeline dữ liệu end-to-end phân tích **khí hậu 20 năm (2005–2025)** và **cảnh báo thời tiết real-time** cho 10 thành phố Việt Nam, xây dựng theo kiến trúc **lakehouse** (HDFS + Delta Lake) với Spark, Kafka và Airflow.

![Hadoop](https://img.shields.io/badge/Hadoop-3.3.6-66CCFF?logo=apachehadoop&logoColor=black)
![Spark](https://img.shields.io/badge/Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.3.3-00ADD4?logo=delta&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.9.0-231F20?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-2496ED?logo=docker&logoColor=white)

> ✅ **Đã hoàn thành 5 giai đoạn.** Gồm hạ tầng, ingest dữ liệu lịch sử vào HDFS bronze, transform bronze → silver → gold (Delta Lake), orchestration bằng Airflow (backfill + pipeline hằng ngày + báo cáo HTML), streaming cảnh báo với Kafka + Spark Structured Streaming, trả lời 6 câu hỏi phân tích và kiểm tra chất lượng dữ liệu tự động. Tiến độ chi tiết ở mục [Lộ trình](#️-lộ-trình).

## ✨ Điểm nổi bật

- **Batch:** xử lý ~1,84 triệu bản ghi thời tiết theo giờ bằng Spark, lưu trên lakehouse (HDFS + Delta Lake) theo kiến trúc medallion: có ACID, MERGE và time travel ngay trên data lake.
- **Streaming:** thu thập thời tiết hiện tại mỗi 15 phút qua Kafka, Spark Structured Streaming phát cảnh báo nắng nóng, mưa lớn, gió mạnh.
- **Orchestration:** Airflow điều phối backfill 20 năm và pipeline hằng ngày (ingest → transform → kiểm tra chất lượng → báo cáo).
- **Hạ tầng dạng code:** toàn bộ cụm chạy bằng Docker Compose, mở được trên GitHub Codespaces mà không cần cài đặt.

## 🏗️ Kiến trúc

```mermaid
flowchart LR
    subgraph SRC[Nguồn: Open-Meteo API]
        A1[Archive API<br/>lịch sử theo giờ]
        A2[Forecast API<br/>hiện tại, 15 phút/lần]
    end

    subgraph BATCH[Batch]
        I[Ingest job] --> L[landing<br/>file tạm]
        L --> B[(bronze<br/>JSON gốc trên HDFS)]
        B --> S1[Spark] --> SV[(silver<br/>Delta table)]
        SV --> S2[Spark] --> G[(gold<br/>Delta: fact / dim)]
        G --> R[📊 Báo cáo khí hậu<br/>HTML]
    end

    subgraph STREAM[Streaming]
        P[Producer] --> K{{Kafka<br/>weather.current}}
        K --> SS[Spark Structured<br/>Streaming]
        SS --> KA{{Kafka<br/>weather.alerts}}
        SS --> B
    end

    A1 --> I
    A2 --> P
    AF[Airflow] -. điều phối .-> I & S1 & S2 & R
```

| Công cụ | Vai trò trong dự án |
|---|---|
| **HDFS** | Lưu trữ của lakehouse, 3 tầng: `bronze` (dữ liệu gốc) → `silver` (đã làm sạch, partition theo năm) → `gold` (bảng phục vụ báo cáo) |
| **Delta Lake** | Table format cho silver/gold: ghi ACID, `MERGE` để nạp lại dữ liệu không trùng, schema enforcement, time travel |
| **Spark** | Làm sạch, chuẩn hóa múi giờ, tổng hợp ngày/tháng/năm, tính xu hướng và bất thường |
| **Kafka** | Nhận dữ liệu thời tiết hiện tại; key theo thành phố để giữ thứ tự trong từng partition |
| **Spark Structured Streaming** | Cửa sổ thời gian theo event time + watermark, phát cảnh báo khi vượt ngưỡng |
| **Airflow** | Lập lịch, phụ thuộc giữa các task, backfill theo năm, retry |
| **Docker Compose** | Dựng cụm theo profile (`hadoop`, `spark`, `kafka`, `airflow`) để tiết kiệm tài nguyên |

## ❓ Câu hỏi phân tích

| # | Câu hỏi | Kết quả |
|---|---|---|
| 1 | Mỗi thành phố đã nóng lên bao nhiêu °C trong 20 năm? | Cả 10 thành phố đều nóng lên **+0,18 → +0,55 °C** (trung bình 2021–2025 so với 2005–2009), xu hướng 0,15–0,40 °C/thập kỷ (`regr_slope`). Nhiều nhất: Nha Trang +0,55, Lào Cai +0,53, Huế +0,47; ít nhất: Buôn Ma Thuột +0,18, Đà Lạt +0,24 |
| 2 | Số ngày nắng nóng ≥ 35°C mỗi năm có xu hướng tăng không? | **Có, rõ nhất ở miền Trung và miền Bắc:** Đà Nẵng 2,6 → 16,6 ngày/năm, Huế 1,8 → 14,8, Hà Nội 9,0 → 20,2, Nha Trang 0,4 → 9,6 (trung bình 5 năm đầu → 5 năm cuối). TP.HCM gần như không đổi (13,8 → 15,0), Buôn Ma Thuột giảm nhẹ, Đà Lạt chưa từng có ngày ≥ 35 °C |
| 3 | Mùa mưa ba miền Bắc – Trung – Nam lệch nhau thế nào? | Bắc mưa tháng 4–10, đỉnh **tháng 8** (320 mm); Nam tháng 5–11, đỉnh **tháng 9** (293 mm); Trung mưa muộn nhất, đỉnh **tháng 10** (356 mm) và còn mưa nhiều tới tháng 12 (tháng mưa = lượng mưa trung bình ≥ 100 mm) |
| 4 | Các đợt mưa cực đoan (> 100 mm/ngày) xảy ra khi nào? | 147 ngày ≥ 100 mm, gộp thành **125 đợt** (ngày liên tiếp, kỹ thuật *gaps and islands*). 118/147 ngày ở miền Trung, dồn vào **tháng 9–11** (86 ngày); miền Nam chỉ 1 ngày. Đợt lớn nhất: Đà Nẵng 22–24/9/2011, 382 mm trong 3 ngày |
| 5 | Tháng nào bất thường nhất so với trung bình nhiều năm? | **Tháng 3/2011** rét bất thường cả miền Bắc: Lào Cai −4,7 °C (z = −3,4), Hà Nội −4,5 °C, Hải Phòng −4,0 °C so với trung bình cùng tháng 2005–2025. Tính trung bình cả 10 thành phố, tháng nóng bất thường nhất là **4/2024** (+2,7 °C) |
| 6 | Thành phố nào có thời tiết dễ chịu nhất quanh năm? | **Buôn Ma Thuột**: 63,6% số ngày dễ chịu, 9/12 tháng đạt ≥ 50%. Tiếp theo Nha Trang, Hải Phòng, Cần Thơ (~44%); thấp nhất TP.HCM (32%). Ngày dễ chịu: nhiệt độ trung bình 18–28 °C, cao nhất ≤ 32 °C, mưa < 5 mm |

**Phạm vi:** Hà Nội, Hải Phòng, Lào Cai, Huế, Đà Nẵng, Nha Trang, Đà Lạt, Buôn Ma Thuột, TP.HCM, Cần Thơ.

Dữ liệu: `fact_weather_daily` 2005–2025 (76.700 dòng), tính bằng `spark/jobs/analyze_q1_q3.py` và `analyze_q4_q6.py`.

**Hạn chế cần biết khi đọc kết quả:**
- **Miền "Trung" gộp cả Tây Nguyên** (Đà Lạt, Buôn Ma Thuột có mùa mưa tháng 5–10) với duyên hải (Huế, Đà Nẵng, Nha Trang, mưa tháng 9–12), nên ở câu 3 miền Trung có "tháng mưa" kéo dài gần cả năm. Tách thêm miền Tây Nguyên trong `dim_location` sẽ cho kết quả sát thực tế hơn.
- **"Dễ chịu" phụ thuộc định nghĩa:** ngưỡng nhiệt độ trung bình từ 18 °C loại phần lớn số ngày ở Đà Lạt (trung bình năm ~18,5 °C), nên Đà Lạt chỉ xếp thứ 5.
- Dữ liệu là reanalysis ERA5 (`era5_seamless`, lưới ~9–25 km), không phải số đo trạm khí tượng: giá trị là trung bình một ô lưới, thường thấp hơn đỉnh nhiệt đo tại trạm.

## 🗂️ Mô hình dữ liệu

**Medallion trên lakehouse (HDFS + Delta Lake)**

| Tầng | Định dạng | Nội dung |
|---|---|---|
| `landing` | JSON (đĩa máy chạy ingest) | Chỗ dừng tạm trước khi đẩy lên HDFS |
| `bronze/` | JSON | Response gốc từ API, không chỉnh sửa, phục vụ chạy lại |
| `silver/` | Delta, partition theo `year` | Dữ liệu theo giờ đã làm sạch, ép kiểu, chuẩn múi giờ `Asia/Ho_Chi_Minh`; nạp bằng `MERGE` nên chạy lại không trùng |
| `gold/` | Delta | Star schema phục vụ báo cáo |

Bronze giữ nguyên file JSON (bất biến, chỉ thêm mới) nên chưa cần table format; Delta bắt đầu từ silver, nơi dữ liệu được cập nhật và đọc nhiều.
Bảng Delta được truy cập theo đường dẫn (``delta.`/lake/silver/...` ``), chưa dùng Hive Metastore.

**Star schema (gold)**

```mermaid
erDiagram
    dim_location ||--o{ fact_weather_daily : ""
    dim_date ||--o{ fact_weather_daily : ""
    dim_location {
        int location_key PK
        string city
        string city_name
        string region
        double latitude
        double longitude
        int elevation_m
    }
    dim_date {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        int day
        int day_of_week
        string season
    }
    fact_weather_daily {
        int date_key FK
        int location_key FK
        int year
        double temp_min
        double temp_max
        double temp_mean
        double precipitation_sum
        double wind_max
        int n_hours
        boolean is_hot_day
    }
```

- **Grain của fact:** 1 dòng = 1 thành phố × 1 ngày (giờ Việt Nam), khóa `(location_key, date_key)`.
- `year` lặp lại trong fact để làm cột partition; `n_hours` là số giờ góp vào ngày đó, dùng để kiểm tra chất lượng (ngày đầu tiên 2005-01-01 chỉ có 17 giờ vì dữ liệu gốc theo UTC).
- `location_key` là surrogate key cố định (1–10); `dim_date` được sinh bằng `sequence()` thay vì lấy từ dữ liệu, nên không thiếu ngày.

## 🚀 Chạy nhanh

Cách nhanh nhất là **GitHub Codespaces** (không cần cài gì): bấm **Code → Codespaces → New with options → 2-core**, sau đó:

```bash
docker compose --profile hadoop --profile spark up -d
docker compose ps
```

Chạy trên máy cá nhân với Docker Desktop, danh sách profile, Web UI và xử lý lỗi: xem [docs/SETUP.md](docs/SETUP.md).

## 📁 Cấu trúc thư mục

```text
de-lab/
├── docker-compose.yml      # Cụm Hadoop, Spark, Kafka, Airflow (chia theo profile)
├── hadoop.env              # Cấu hình core-site / hdfs-site / yarn-site
├── .devcontainer/          # Cấu hình GitHub Codespaces
├── airflow/
│   ├── Dockerfile          # Airflow + Java + Spark provider
│   └── dags/               # DAG điều phối pipeline
├── ingest/                 # Tải dữ liệu Open-Meteo → landing → HDFS bronze
├── spark/conf/             # spark-defaults.conf: HDFS, Delta Lake, Kafka connector
├── spark/jobs/             # Spark batch & streaming jobs
├── kafka/                  # Producer
├── data/                   # Dữ liệu mẫu
└── docs/                   # Tài liệu cài đặt, hình ảnh
```

## 🗺️ Lộ trình

- [x] **Giai đoạn 0 – Hạ tầng:** Docker Compose cho HDFS, Spark, Kafka, Airflow; chạy trên Codespaces
- [x] **Giai đoạn 1 – Ingest:** nạp dữ liệu lịch sử từ Open-Meteo vào HDFS bronze
  - 210 file JSON (10 thành phố × 21 năm, 2005–2025), ~1,84 triệu bản ghi theo giờ, ~105 MB, partition kiểu Hive `city=<slug>/year=<yyyy>`
  - Ingest có retry khi timeout, ghi file atomic (file tạm rồi đổi tên), bỏ qua file đã tải nên chạy lại được an toàn
- [x] **Giai đoạn 2 – Transform:** Spark bronze → silver → gold (Delta Lake)
  - `bronze_to_silver`: 1.840.730 dòng theo giờ, partition theo `year`, nạp bằng `MERGE` (chạy lại: 0 dòng chèn thêm, không trùng)
  - `silver_to_gold`: `dim_location` (10), `dim_date` (7.670), `fact_weather_daily` (76.700); dim ghi đè, fact `MERGE` theo khóa
  - Kiểm tra chất lượng trước khi ghi: số dòng, trùng khóa, thứ tự `temp_min ≤ temp_mean ≤ temp_max`, đủ 24 giờ/ngày, toàn vẹn tham chiếu fact → dim (`left_anti` join)
- [x] **Giai đoạn 3 – Orchestration:** DAG backfill + DAG hằng ngày, sinh báo cáo HTML
  - `weather_backfill` (mỗi năm 1 run, `catchup`, `depends_on_past`): fetch chia theo 10 thành phố bằng dynamic task mapping, pool `open_meteo` 1 slot để gọi API lần lượt → upload WebHDFS → `bronze_to_silver --year` → `silver_to_gold --year`. Đã nạp đủ 2005–2025 (3.650–3.660 dòng fact mỗi năm, tổng 76.700; kiểm tra chất lượng đạt)
  - `weather_daily` (`@daily`, ngày D = `ds − 7` vì ERA5 trễ ~6 ngày): fetch → upload → silver → gold → `report_daily` xuất `data/reports/<D>.html` (so với trung bình cùng tháng 2005–2025, cảnh báo nắng nóng / mưa to / lệch nhiệt). Catchup 9 run (D = 18–26/11/2026) đều thành công, ~12 phút/run
- [x] **Giai đoạn 4 – Streaming:** Kafka producer + Spark Streaming phát cảnh báo
  - `kafka/weather_producer.py`: 1 lượt gọi Forecast API (`current=`) cho cả 10 thành phố → topic `weather.current`, key = thành phố (giữ thứ tự trong partition), `acks=all`. Cờ `--demo` gửi 5 giây/lần, chèn giá trị cực đoan và ~5% message lùi `event_time` 1 giờ để kiểm tra watermark
  - `spark/jobs/stream_alerts.py`: 1 app, 2 query. (1) ghi **mọi** bản ghi (kể cả trùng, trễ) vào bronze Delta `weather_current`, partition theo ngày. (2) watermark + `dropDuplicatesWithinWatermark` → window theo event time × thành phố → cảnh báo nắng nóng (≥ 35 °C), mưa to (tổng ≥ 30 mm), gió mạnh (giật ≥ 60 km/h) gộp trong mảng `alert_types` → topic `weather.alerts`. `outputMode("append")`: mỗi window phát đúng 1 lần khi đã đóng. Giới hạn `spark.cores.max=1` để job batch vẫn còn core
  - Chạy thật ở chế độ demo (window 1 phút, watermark 30 giây): ~9 phút, bronze 1.080 bản ghi trong đó 56 bản trễ (≈ 5%) vẫn được giữ, còn cảnh báo không có window nào của các bản trễ (đã bị watermark loại)
- [x] **Giai đoạn 5 – Hoàn thiện:** trả lời câu hỏi phân tích trên star schema, kiểm tra chất lượng dữ liệu tự động
  - `analyze_q1_q3.py`, `analyze_q4_q6.py`: join `fact_weather_daily` với 2 dim (broadcast join), trả lời 6 câu hỏi ở mục [Câu hỏi phân tích](#-câu-hỏi-phân-tích). Kỹ thuật: tổng hợp có điều kiện, `regr_slope` cho xu hướng, pivot miền × tháng, *gaps and islands* gom ngày mưa liên tiếp thành đợt, z-score so với trung bình cùng tháng
  - `dq_checks.py`: 7 kiểm tra trên gold, ghi lịch sử vào bảng Delta `gold/dq_results`. ERROR (dừng DAG): trùng khóa, mỗi thành phố đủ 365/366 ngày mỗi năm, giá trị trong khoảng hợp lý (nhiệt độ −10…45 °C, mưa 0…500 mm, gió 0…250 km/h, `temp_min ≤ temp_mean ≤ temp_max`, đủ 24 giờ), toàn vẹn tham chiếu fact → dim, đối soát số (thành phố, ngày) giữa silver và gold. WARN: đủ năm 2005–2025, độ tươi (ngày mới nhất cách hôm nay ≤ 9 ngày)
  - Gắn `dq_checks` vào `weather_daily` giữa gold và report. Lần chạy đầu bắt được 1 lỗi thật: gold thiếu ngày 27/11/2026 (silver có) do job bị dừng giữa chừng → chạy lại, cả 7 kiểm tra đạt. Catchup 22 run (D = 18/11 → 9/12/2026) đều thành công

## 💡 Bài học

Những lỗi và điều bất ngờ gặp khi dựng và chạy pipeline, kèm cách xử lý.

**Dữ liệu & Delta Lake**

| Vấn đề | Nguyên nhân | Cách xử lý |
|---|---|---|
| Dữ liệu lịch sử không đồng nhất giữa các năm | Model mặc định `best_match` của Open-Meteo tự đổi nguồn dữ liệu theo khoảng thời gian | Cố định `models=era5_seamless` khi ingest để cả 21 năm cùng một nguồn |
| Docker bị khởi động lại khi `silver_to_gold` đang ghi | Codespace bị ngắt giữa chừng | Không cần dọn dẹp: Delta chỉ ghi nhận dữ liệu khi commit vào `_delta_log`, file Parquet ghi dở bị bỏ qua (tính **atomic**). Chạy lại job là đủ |
| `MERGE` chạy lại báo `numOutputRows` = toàn bộ bảng, tưởng bị nhân đôi | `numOutputRows` là số dòng được *ghi lại* ra file mới, không phải số dòng thêm vào | Xem `numTargetRowsInserted` trong `DESCRIBE HISTORY` (= 0 khi chạy lại) để xác nhận job **idempotent** |

**Hạ tầng (HDFS, Spark, Airflow, Docker)**

| Vấn đề | Nguyên nhân | Cách xử lý |
|---|---|---|
| File trên HDFS báo thiếu bản sao (under-replicated) dù cụm chỉ có 1 datanode | Hệ số replication do *client* quyết định khi ghi, không phải do namenode | Đặt `spark.hadoop.dfs.replication 1` trong `spark/conf/spark-defaults.conf` (mọi Spark process đọc qua `SPARK_CONF_DIR`) |
| Airflow `SparkSubmitOperator` không kết nối được master | Spark provider ghép master thành `host:port` | Khai báo connection dạng JSON: `{"conn_type":"spark","host":"spark://spark-master","port":7077}` |
| Job batch chờ mãi không được cấp core | App streaming không giới hạn `spark.cores.max` chiếm hết core của cụm standalone | Đặt `spark.cores.max` cho app streaming |
| Lỗi lệch phiên bản Python giữa driver và executor | Driver chạy trong container Airflow, executor chạy trên Spark worker | Cùng Python 3.10 ở cả 2 phía: image Airflow `python3.10` + image Spark `3.5.3-java17-python3` (Ubuntu 22.04; tag `3.5.3-python3` là Ubuntu 20.04, Python 3.8). Lỗi chỉ lộ ra khi job cần Python worker trên executor; đặt `spark.driver.host=airflow-scheduler` |
| Log Airflow hiện `***-scheduler` thay cho `airflow-scheduler` | Airflow che mọi chuỗi trùng với mật khẩu (`airflow`) | Không phải lỗi, chỉ là cơ chế che thông tin nhạy cảm |
| Log task Airflow không hiện gì cho tới khi script Python chạy xong | Python buffer `stdout` khi không ghi ra terminal | Chạy `python -u` trong `BashOperator` (hoặc đặt `PYTHONUNBUFFERED=1`) |
| Spark ghi HDFS lỗi: *could only be written to 0 of the 1 minReplication nodes … 1 node(s) are excluded* | Ổ Codespace (32 GB) đầy: datanode lưu block trên cùng ổ với Docker, còn ít hơn ~1 block trống thì namenode loại datanode. Thủ phạm chính: mỗi Spark app để lại ~180 MB (jar + log) trong `SPARK_WORKER_DIR` | Dọn image và build cache cũ (`docker builder prune -af`), bật `spark.worker.cleanup.*` (xóa thư mục app đã kết thúc > 1 giờ). Gold không hỏng nhờ Delta atomic, chỉ cần chạy lại task |
| Job Spark chết ngẫu nhiên sau 1–2 phút: exit 143, *SparkContext was shut down*, log có `Invoking stop() from shutdown hook`; không có OOM | Codespace 8 GB hết RAM: lúc nghỉ đã dùng ~4,4 GB (các container + VS Code), mỗi job xin thêm 2 executor × 1 GB. Khi RAM trống tụt dưới ~10% (~850 MB), host gửi SIGTERM giết JVM (driver lẫn executor). Bắt bằng `strace`: SIGTERM đến từ ngoài container (`si_pid=0`); ghi `free -m` mỗi 2 giây thấy lần nào bị giết cũng đúng lúc RAM chạm ngưỡng | Giới hạn mỗi job 1 executor (`spark.cores.max=1`, daily dùng `executor.memory=768m`) trong `SPARK_CONF` của DAG; tắt `airflow-webserver` khi không xem UI. Dữ liệu 1 ngày rất nhỏ nên không chậm đi đáng kể |
| Task `up_for_retry` mãi không chạy lại | DAG đang bị pause: scheduler vẫn sống nhưng không xếp lịch task nào | Kiểm tra cột `paused` trong `airflow dags list`, `unpause` rồi chạy lại |
| Job Spark chết ngay trên Linux: `ModuleNotFoundError: asyncio.windows_events` | Pylance (bật auto-import) tự thêm `from asyncio.windows_events import NULL` khi gõ `NULL`, module này chỉ có trên Windows | Xóa import; trong Spark dùng `F.lit(None)` (hoặc `when` không `otherwise`) thay cho NULL. Soát lại phần import trước khi commit |
| Sau khi Codespace thức dậy, container báo `Exited (128)`: *container with given ID already exists* | Docker daemon khởi động lại đột ngột, chính sách `restart` không bật lại được container | `docker compose --profile ... up -d` (không dùng `down` vì HDFS lưu trong container, `down` là mất dữ liệu) |

## 📚 Nguồn dữ liệu

Dữ liệu thời tiết từ [Open-Meteo](https://open-meteo.com/) (Historical Weather API dựa trên ERA5 reanalysis và Forecast API), giấy phép [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Số liệu là dữ liệu mô hình theo ô lưới nên có thể lệch nhẹ so với trạm đo thực tế.

## 👤 Tác giả

[lamntg3625@gmail.com](mailto:lamntg3625@gmail.com) · [GitHub @lamnt01](https://github.com/lamnt01)
