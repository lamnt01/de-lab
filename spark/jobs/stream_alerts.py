"""GĐ4b: Spark Structured Streaming đọc `weather.current`, lưu bronze + phát cảnh báo ra `weather.alerts`.

                                 ┌─> query 1 (bronze): append Delta /lake/bronze/weather_current
Kafka weather.current ─> parse ──┤
   (JSON, key = city)            └─> watermark + bỏ trùng -> query 2 (alerts): window theo event_time
                                                              -> vượt ngưỡng -> Kafka weather.alerts

Cảnh báo trong mỗi window (theo thành phố):
    HOT        : max(temperature)   >= 35 °C
    HEAVY_RAIN : sum(precipitation) >= 30 mm   (precipitation là mm trong 15 phút -> cộng cả window)
    STRONG_WIND: max(wind_gusts)    >= 60 km/h

Event time vs processing time: window tính theo `event_time` trong message (lúc đo), không theo
lúc Spark nhận được -> message tới trễ vẫn rơi đúng window, miễn là chưa quá watermark.

Watermark = "trễ tối đa chấp nhận được". Spark theo dõi max(event_time) đã thấy;
mọi message có event_time < max - watermark bị BỎ QUA, và window kết thúc trước mốc đó được coi là đóng.
outputMode("append"): mỗi window chỉ phát 1 lần, khi đã đóng -> không phát cảnh báo trùng,
đổi lại độ trễ = độ dài window + watermark. ("update" phát sớm nhưng phát lại mỗi lần window đổi.)

    chế độ   window      watermark   độ trễ cảnh báo
    thật     1 hour      15 minutes  ~1 giờ 15 phút  (dữ liệu 15 phút/lần)
    --demo   1 minute    30 seconds  ~1,5 phút        (producer --demo gửi 5 giây/lần)

Chạy (terminal Codespace, cần --profile hadoop --profile spark --profile kafka):
    docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-jobs/stream_alerts.py --demo
Dừng: Ctrl+C (KHÔNG phải Ctrl+Z). Chạy lại sẽ đọc tiếp từ offset đã lưu trong checkpoint.

Đổi --demo <-> thật, hoặc đổi spark.sql.shuffle.partitions -> xóa checkpoint trước
(state trong checkpoint gắn với cấu hình lúc chạy lần đầu):
    docker exec namenode hdfs dfs -rm -r -f /lake/_checkpoints/stream_alerts
"""

import argparse
from asyncio.windows_events import NULL

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

KAFKA = "kafka:9092"  # listener nội bộ trong mạng Docker
TOPIC_IN = "weather.current"
TOPIC_OUT = "weather.alerts"
BRONZE = "hdfs://namenode:8020/lake/bronze/weather_current"
CHECKPOINT = "hdfs://namenode:8020/lake/_checkpoints/stream_alerts"

HOT_C = 35.0
HEAVY_RAIN_MM = 30.0
STRONG_WIND_KMH = 60.0

SCHEMA = StructType(
    [
        StructField("city", StringType()),
        StructField("event_time", StringType()),
        StructField("temperature", DoubleType()),
        StructField("humidity", IntegerType()),
        StructField("precipitation", DoubleType()),
        StructField("wind_speed", DoubleType()),
        StructField("wind_gusts", DoubleType()),
        StructField("weather_code", IntegerType()),
        StructField("ingested_at", StringType()),
    ]
)


def read_events(spark: SparkSession) -> DataFrame:
    """Kafka -> DataFrame đã parse (chưa watermark, chưa bỏ trùng)."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", TOPIC_IN)
        # earliest chỉ áp dụng lần chạy đầu; các lần sau đọc tiếp từ offset trong checkpoint
        .option("startingOffsets", "earliest")
        .load()
    )
    # raw có các cột: key, value (binary), topic, partition, offset, timestamp, ...

    # TODO 1:
    #   a) value (binary) -> string -> from_json theo SCHEMA, rồi bung ra thành cột ("parsed.*")
    #      (xem lại spark/jobs/stream_orders.py ở GĐ0)
    #   b) event_time, ingested_at: string -> timestamp (F.to_timestamp)
    #   c) bỏ dòng parse lỗi: city hoặc event_time null

    return (
        raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("o"))
        .select("o.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("ingested_at", F.to_timestamp("ingested_at"))
        .filter(F.col("city").isNotNull() & F.col("event_time").isNotNull())
    )


def dedup_events(events: DataFrame, watermark: str) -> DataFrame:
    """Watermark + bỏ trùng theo (city, event_time) -> đầu vào cho cảnh báo."""
    # TODO 2:
    #   a) .withWatermark("event_time", watermark)
    #   b) .dropDuplicatesWithinWatermark([...]) theo city, event_time
    #      Vì sao trùng? producer gọi API lỗi thì gửi lại dữ liệu cũ; Kafka at-least-once cũng có thể gửi lặp.
    #      Bản "WithinWatermark" (Spark 3.5) chỉ nhớ khóa trong khoảng watermark -> state không phình mãi.
    #   a) phải đứng trước b). Message trễ quá watermark bị loại ở bước này.

    return events.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(
        ["city", "event_time"]
    )


def write_bronze(events: DataFrame) -> StreamingQuery:
    """Query 1: lưu MỌI bản ghi vào Delta bronze (append), partition theo ngày.

    Nhận events CHƯA watermark/bỏ trùng: bronze là dữ liệu gốc, giữ cả bản trùng và bản tới trễ
    (silver sau này tự lọc). Query này không có state nên không cần watermark.
    """
    # TODO 3:
    #   - thêm cột event_date = F.to_date("event_time")
    #   - events.writeStream.format("delta").outputMode("append")
    #       .partitionBy("event_date")
    #       .option("checkpointLocation", f"{CHECKPOINT}/bronze")
    #       .trigger(processingTime="1 minute")   # gom 1 phút/lần -> ít file nhỏ hơn
    #       .queryName("bronze")
    #       .start(BRONZE)
    #   Mỗi query PHẢI có checkpoint riêng (offset + state của query nào lưu chỗ đó).
    return (
        events.withColumn("event_date", F.to_date("event_time"))
        .writeStream.format("delta")
        .outputMode("append")
        .partitionBy("event_date")
        .option("checkpointLocation", f"{CHECKPOINT}/bronze")
        .trigger(processingTime="1 minute")
        .queryName("bronze")
        .start(BRONZE)
    )


def build_alerts(events: DataFrame, window: str) -> DataFrame:
    """Window theo event_time x city -> chỉ giữ window vượt ít nhất 1 ngưỡng."""
    # TODO 4: tổng hợp
    #   events.groupBy(F.window("event_time", window), "city").agg(
    #       max_temp     = max temperature,
    #       total_precip = sum precipitation (làm tròn 1),
    #       max_gusts    = max wind_gusts,
    #       n_events     = số bản ghi,
    #   )
    #
    # TODO 5: cờ cảnh báo
    #   - alert_types = mảng tên cảnh báo đã vượt, vd ["HOT", "STRONG_WIND"]:
    #       F.array_compact(F.array(
    #           F.when(<điều kiện HOT>, F.lit("HOT")),
    #           F.when(<điều kiện HEAVY_RAIN>, F.lit("HEAVY_RAIN")),
    #           F.when(<điều kiện STRONG_WIND>, F.lit("STRONG_WIND")),
    #       ))
    #     (when không có otherwise -> null; array_compact bỏ null)
    #   - chỉ giữ dòng có cảnh báo: F.size("alert_types") > 0
    #   - tách window thành window_start = F.col("window.start"), window_end = F.col("window.end"), bỏ cột window

    return (
        events.groupBy(F.window("event_time", window), "city")
        .agg(
            F.max("temperature").alias("max_temp"),
            F.round(F.sum("precipitation"), 1).alias("total_precip"),
            F.max("wind_gusts").alias("max_gusts"),
            F.count("*").alias("n_events"),
        )
        .withColumn(
            "alert_types",
            F.array_compact(
                F.array(
                    F.when(F.col("max_temp") >= HOT_C, F.lit("HOT")),
                    F.when(F.col("total_precip") >= HEAVY_RAIN_MM, F.lit("HEAVY_RAIN")),
                    F.when(F.col("max_gusts") >= STRONG_WIND_KMH, F.lit("STRONG_WIND")),
                )
            ),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
        .filter(F.size("alert_types") > 0)
    )


def write_alerts(alerts: DataFrame) -> StreamingQuery:
    """Query 2: ghi cảnh báo ra Kafka (key = city, value = JSON)."""
    # TODO 6:
    #   Kafka sink cần đúng 2 cột tên `key` và `value` (string hoặc binary):
    #   - key   = city
    #   - value = F.to_json(F.struct(<mọi cột của alerts>))   (gợi ý: F.struct(*alerts.columns))
    #   rồi:
    #   .writeStream.format("kafka").outputMode("append")
    #       .option("kafka.bootstrap.servers", KAFKA)
    #       .option("topic", TOPIC_OUT)
    #       .option("checkpointLocation", f"{CHECKPOINT}/alerts")
    #       .queryName("alerts")
    #       .start()

    return (
        alerts.withColumn("value", F.to_json(F.struct(*alerts.columns)))
        .withColumn("key", F.col("city"))
        .select("key", "value")
        .writeStream.format("kafka")
        .outputMode("append")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", TOPIC_OUT)
        .option("checkpointLocation", f"{CHECKPOINT}/alerts")
        .queryName("alerts")
        .start()
    )


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="weather.current -> bronze + weather.alerts"
    )
    p.add_argument(
        "--demo",
        action="store_true",
        help="window 1 phút, watermark 30 giây (đi kèm producer --demo)",
    )
    return p.parse_args()


def main() -> None:
    args = parse_args()
    window, watermark = (
        ("1 minute", "30 seconds") if args.demo else ("1 hour", "15 minutes")
    )

    spark = (
        SparkSession.builder.appName("stream_alerts")  # type: ignore
        .config("spark.sql.session.timeZone", "UTC")
        # Bài học 3: app streaming không giới hạn sẽ giữ hết 2 core -> job batch (Airflow) chờ mãi
        .config("spark.cores.max", "1")
        .config("spark.executor.memory", "768m")
        # Mặc định 200 partition cho shuffle -> 200 state store cho dữ liệu vài chục dòng/phút, rất chậm.
        # Giá trị này bị khóa vào checkpoint ở lần chạy đầu.
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"window={window}, watermark={watermark}")

    events = read_events(spark)
    write_bronze(events)
    write_alerts(build_alerts(dedup_events(events, watermark), window))

    # 2 query chạy song song trong cùng 1 app; dừng khi 1 trong 2 lỗi hoặc Ctrl+C
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
