"""Giai đoạn 2 – Job 2: silver (theo giờ) -> gold (star schema, theo ngày).

Vào : /lake/silver/weather_hourly        (Delta, 1 dòng = 1 thành phố x 1 giờ, giờ VN)
Ra  : /lake/gold/dim_location            (10 dòng)
      /lake/gold/dim_date                (9.496 dòng: 2005-01-01 .. 2030-12-31, sinh sẵn cho DAG daily)
      /lake/gold/fact_weather_daily      (76.700 dòng cho 2005–2025 = 10 thành phố x 7.670 ngày,
                                          +10 dòng mỗi lần chạy --date; partition theo year)

Grain của fact: 1 dòng = 1 thành phố x 1 ngày (giờ VN). Khóa: (location_key, date_key)

Chạy: docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-jobs/silver_to_gold.py

GĐ3 – cùng tham số với bronze_to_silver (DAG truyền giống nhau cho 2 job):
    (không tham số)     fact cho 2005-01-01 -> 2025-12-31                (như GĐ2)
    --year 2010         chỉ tính lại fact các ngày năm 2010 rồi MERGE
    --date 2026-11-24   chỉ tính lại fact ngày đó rồi MERGE (10 dòng)
    Dim luôn sinh lại toàn bộ (nhỏ) và overwrite.
"""

import argparse
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SILVER = "hdfs://namenode:8020/lake/silver/weather_hourly"
GOLD = "hdfs://namenode:8020/lake/gold"
DIM_LOCATION = f"{GOLD}/dim_location"
DIM_DATE = f"{GOLD}/dim_date"
FACT_DAILY = f"{GOLD}/fact_weather_daily"

FIRST_DATE, LAST_DATE = (
    "2005-01-01",
    "2025-12-31",
)  # phạm vi fact khi chạy không tham số
# dim_date sinh sẵn tới tương lai: DAG daily nạp ngày 2026+ thì date_key vẫn có trong dim
DIM_DATE_LAST = "2030-12-31"
N_CITIES = 10
HOT_DAY_C = 35.0  # câu hỏi 2: ngày nắng nóng khi nhiệt độ cao nhất >= 35°C

# Chép từ ingest/cities.py (container Spark chỉ mount spark/jobs nên không import được)
# location_key cố định theo thứ tự dưới đây -> chạy lại nhiều lần khóa không đổi
CITIES = [
    (1,  "hanoi",       "Hà Nội",          "Bắc",   21.0285, 105.8542),
    (2,  "haiphong",    "Hải Phòng",       "Bắc",   20.8449, 106.6881),
    (3,  "laocai",      "Lào Cai",         "Bắc",   22.4856, 103.9707),
    (4,  "hue",         "Huế",             "Trung", 16.4637, 107.5909),
    (5,  "danang",      "Đà Nẵng",         "Trung", 16.0544, 108.2022),
    (6,  "nhatrang",    "Nha Trang",       "Trung", 12.2388, 109.1967),
    (7,  "dalat",       "Đà Lạt",          "Trung", 11.9404, 108.4583),
    (8,  "buonmathuot", "Buôn Ma Thuột",   "Trung", 12.6667, 108.0500),
    (9,  "hcm",         "TP. Hồ Chí Minh", "Nam",   10.8231, 106.6297),
    (10, "cantho",      "Cần Thơ",         "Nam",   10.0452, 105.7469),
]  # fmt: skip
CITY_SCHEMA = "location_key int, city string, city_name string, region string, latitude double, longitude double"


def resolve_range(year: int | None, day: date | None) -> tuple[str, str]:
    """Từ tham số dòng lệnh -> (first_date, last_date) dạng "YYYY-MM-DD" (giờ VN)."""
    # GĐ3 – TODO 6: giống resolve_scope ở bronze_to_silver nhưng chỉ cần khoảng ngày
    #   - day   -> (day, day)
    #   - year  -> (01/01/year, 31/12/year)
    #   - không -> (FIRST_DATE, LAST_DATE)

    if day is not None:
        first_date = last_date = day.isoformat()
    elif year is not None:
        first_date = f"{year}-01-01"
        last_date = f"{year}-12-31"
    else:
        first_date = FIRST_DATE
        last_date = LAST_DATE

    return first_date, last_date


def read_silver(spark: SparkSession, first_date: str, last_date: str) -> DataFrame:
    """Đọc silver, chỉ giữ date_local trong [first_date, last_date]."""
    # GĐ3 – TODO 7: lọc theo date_local VÀ theo year
    #   silver partition theo year: chỉ lọc date_local thì Delta vẫn phải mở file của mọi năm
    #   (không biết date_local 2026-11-24 nằm ở partition nào). Thêm điều kiện
    #   year nằm trong [năm của first_date, năm của last_date] -> Delta chỉ đọc partition đó
    #   (partition pruning). Gợi ý: int(first_date[:4])
    first_year = int(first_date[:4])
    last_year = int(last_date[:4])

    return (
        spark.read.format("delta")
        .load(SILVER)
        .filter(F.col("date_local").between(first_date, last_date))
        .filter(F.col("year").between(first_year, last_year))
    )


def build_dim_location(spark: SparkSession, silver: DataFrame) -> DataFrame:
    """dim_location: location_key, city, city_name, region, latitude, longitude, elevation_m.

    Kết quả: 10 dòng.
    """
    # TODO 1:
    #   - Tạo DataFrame từ CITIES: spark.createDataFrame(CITIES, CITY_SCHEMA)
    #   - elevation chỉ có trong silver (lấy từ API): lấy 1 giá trị mỗi city
    #       silver.select("city", "elevation").distinct()   -> 10 dòng
    #     rồi join vào theo "city", đổi tên + ép kiểu thành elevation_m (int)
    #   - Vì sao KHÔNG lấy region từ silver? (gợi ý: dim là "nguồn sự thật" về thuộc tính thành phố;
    #     fact chỉ giữ khóa + số đo)

    cities = spark.createDataFrame(CITIES, CITY_SCHEMA)
    elevations = silver.select(
        "city", F.col("elevation").cast("int").alias("elevation_m")
    ).distinct()

    return cities.join(elevations, on="city", how="left")


def build_dim_date(spark: SparkSession) -> DataFrame:
    """dim_date: date_key, full_date, year, quarter, month, day, day_of_week, season.

    Kết quả: 9.496 dòng (26 năm, 6 năm nhuận). KHÔNG đọc từ silver: dim ngày được SINH ra.
    """
    # GĐ3 – TODO 8: sinh tới DIM_DATE_LAST thay vì LAST_DATE (sửa docstring: số dòng mới là bao nhiêu?)
    # TODO 2:
    #   - Sinh dãy ngày bằng SQL, không cần vòng lặp Python:
    #       spark.sql(f"SELECT explode(sequence(DATE'{FIRST_DATE}', DATE'{LAST_DATE}', INTERVAL 1 DAY)) AS full_date")
    #   - date_key = số nguyên dạng yyyyMMdd, vd 2020-01-31 -> 20200131
    #       Gợi ý: F.date_format("full_date", "yyyyMMdd").cast("int")
    #   - year, quarter, month, day: F.year / F.quarter / F.month / F.dayofmonth
    #   - day_of_week: F.dayofweek (1 = Chủ nhật ... 7 = Thứ bảy, quy ước của Spark)
    #   - season theo tháng (dùng F.when ... .otherwise):
    #       12, 1, 2 -> "Đông" | 3–5 -> "Xuân" | 6–8 -> "Hạ" | 9–11 -> "Thu"
    #     (mùa mưa mỗi miền lệch nhau nên câu hỏi 3 sẽ phân tích theo month, không theo season)

    return (
        spark.sql(
            f"SELECT explode(sequence(DATE'{FIRST_DATE}', DATE'{DIM_DATE_LAST}', INTERVAL 1 DAY)) AS full_date"
        )
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
        .withColumn(
            "season",
            F.when(F.col("month").isin(1, 12, 2), "Đông")
            .when(F.col("month").between(3, 5), "Xuân")
            .when(F.col("month").between(6, 8), "Hạ")
            .otherwise("Thu"),
        )
    )


def build_fact_daily(silver: DataFrame, dim_location: DataFrame) -> DataFrame:
    """fact_weather_daily: date_key, location_key, year, temp_min, temp_max, temp_mean,
    precipitation_sum, wind_max, n_hours, is_hot_day.
    """
    # TODO 3: gom 24 dòng theo giờ -> 1 dòng theo ngày
    #   - groupBy("city", "date_local", "year").agg(...)
    #       temp_min / temp_max / temp_mean  : min / max / avg của temperature_2m
    #       precipitation_sum                : sum của precipitation
    #       wind_max                         : max của wind_gusts_10m
    #       n_hours                          : số giờ có dữ liệu trong ngày (để kiểm tra chất lượng)
    #     Làm tròn temp_mean 2 chữ số (F.round) cho dễ đọc
    #   - is_hot_day = temp_max >= HOT_DAY_C
    #   - date_key: cùng công thức yyyyMMdd như TODO 2, tính từ date_local
    #   - Đổi city -> location_key: join với dim_location.select("city", "location_key")
    #       dim chỉ 10 dòng -> dùng F.broadcast(...) để tránh shuffle bảng fact
    #   - Chỉ giữ cột theo docstring (bỏ city, date_local: thuộc tính nằm ở dim, fact giữ khóa)

    return (
        silver.groupBy("city", "date_local", "year")
        .agg(
            F.min("temperature_2m").alias("temp_min"),
            F.max("temperature_2m").alias("temp_max"),
            F.round(F.avg("temperature_2m"), 2).alias("temp_mean"),
            F.round(F.sum("precipitation"), 2).alias("precipitation_sum"),
            F.max("wind_gusts_10m").alias("wind_max"),
            F.count("hour").alias("n_hours"),
        )
        .withColumn("is_hot_day", F.col("temp_max") >= HOT_DAY_C)
        .withColumn("date_key", F.date_format("date_local", "yyyyMMdd").cast("int"))
        .join(F.broadcast(dim_location.select("city", "location_key")), on="city")
        .select(
            "date_key",
            "location_key",
            "year",
            "temp_min",
            "temp_max",
            "temp_mean",
            "precipitation_sum",
            "wind_max",
            "n_hours",
            "is_hot_day",
        )
    )


def check_quality(
    fact: DataFrame,
    dim_location: DataFrame,
    dim_date: DataFrame,
    first_date: str,
    last_date: str,
) -> None:
    """Sai thì raise ValueError (gom hết lỗi rồi mới raise, giống bronze_to_silver)."""
    # GĐ3 – TODO 9: số dòng mong đợi không còn cố định 76.700
    #   expected = N_CITIES * số ngày trong [first_date, last_date] (tính cả 2 đầu)
    #   Gợi ý: (date.fromisoformat(last_date) - date.fromisoformat(first_date)).days + 1
    #   Thay 76700 ở cả điều kiện lẫn câu thông báo lỗi bằng expected
    # TODO 4:
    #   a) số dòng fact == 10 * 7.670 = 76.700; không trùng (location_key, date_key)
    #   b) n_hours: ngày thường = 24. Ngoại lệ 2005-01-01 chỉ có 17 giờ (vì sao? xem bronze_to_silver)
    #      -> đếm số ngày có n_hours != 24, trừ ngày 20050101
    #   c) toàn vẹn tham chiếu (referential integrity): mọi date_key/location_key trong fact phải có trong dim
    #      Gợi ý: fact.join(dim_date, "date_key", "left_anti").count() == 0
    #      (left_anti = giữ dòng bên trái KHÔNG khớp bên phải; tương tự cho dim_location)
    #   d) temp_min <= temp_mean <= temp_max

    row_check = fact.agg(
        F.count("*").alias("total"),
        F.countDistinct("location_key", "date_key").alias("total_distinct"),
        F.sum(
            (
                (F.col("temp_min") > F.col("temp_mean"))
                | (F.col("temp_mean") > F.col("temp_max"))
            ).cast("int")
        ).alias("num_bad_temp_order"),
        F.sum(
            ((F.col("n_hours") != 24) & (F.col("date_key") != 20050101)).cast("int")
        ).alias("num_bad_hour"),
    ).first()
    assert row_check is not None

    print(row_check)

    n_days = (date.fromisoformat(last_date) - date.fromisoformat(first_date)).days + 1
    expected = N_CITIES * n_days

    errors = []
    if row_check["total"] != expected:
        errors.append(f"Lỗi: cần {expected} dòng, hiện có {row_check['total']}")
    if row_check["total"] - row_check["total_distinct"] > 0:
        errors.append("Lỗi: Có bản ghi bị trùng")
    if row_check["num_bad_hour"] > 0:
        errors.append("Lỗi: n_hours có ngày không đủ 24h")
    if fact.join(dim_date, "date_key", "left_anti").count() != 0:
        errors.append("Lỗi: mọi date_key trong fact phải có trong dim")
    if fact.join(dim_location, "location_key", "left_anti").count() != 0:
        errors.append("Lỗi: mọi location_key trong fact phải có trong dim")
    if row_check["num_bad_temp_order"] > 0:
        errors.append("Lỗi: Có sai phạm về mặt tính toán trung bình")

    if errors:
        raise ValueError("\n".join(errors))


def write_dim(df: DataFrame, path: str) -> None:
    """Dim nhỏ, sinh lại toàn bộ mỗi lần chạy -> overwrite."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(
        path
    )


def write_fact(spark: SparkSession, df: DataFrame) -> None:
    """Fact: lần đầu ghi mới (partition theo year), các lần sau MERGE theo khóa."""
    # TODO 5: giống write_silver ở bronze_to_silver
    #   - Khóa khớp: location_key, date_key (+ year để Delta bỏ qua partition không liên quan)

    if not DeltaTable.isDeltaTable(spark, FACT_DAILY):
        df.write.format("delta").partitionBy("year").save(FACT_DAILY)
    else:
        DeltaTable.forPath(spark, FACT_DAILY).alias("t").merge(
            df.alias("s"),
            "t.location_key = s.location_key AND t.date_key = s.date_key AND t.year = s.year",
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="silver -> gold")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--year", type=int, help="tính lại fact 1 năm (giờ VN)")
    mode.add_argument(
        "--date", type=date.fromisoformat, help="1 ngày giờ VN, YYYY-MM-DD"
    )
    return p.parse_args()


def main() -> None:
    args = parse_args()
    first_date, last_date = resolve_range(args.year, args.date)
    print(f"Tính fact cho date_local trong [{first_date}, {last_date}]")

    spark = (
        SparkSession.builder.appName("silver_to_gold")  # type: ignore
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    silver = read_silver(spark, first_date, last_date)

    dim_location = build_dim_location(spark, silver)
    dim_date = build_dim_date(spark)
    fact = build_fact_daily(silver, dim_location)
    fact.cache()  # check_quality và write_fact cùng dùng

    check_quality(fact, dim_location, dim_date, first_date, last_date)

    write_dim(dim_location, DIM_LOCATION)
    write_dim(dim_date, DIM_DATE)
    write_fact(spark, fact)

    # Xem nhanh kết quả
    out = spark.read.format("delta").load(FACT_DAILY)
    print(f"fact_weather_daily: {out.count():,} dòng")
    out.orderBy("location_key", "date_key").show(5)

    spark.stop()


if __name__ == "__main__":
    main()
