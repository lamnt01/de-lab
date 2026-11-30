"""Giai đoạn 2 – Job 2: silver (theo giờ) -> gold (star schema, theo ngày).

Vào : /lake/silver/weather_hourly        (Delta, 1 dòng = 1 thành phố x 1 giờ, giờ VN)
Ra  : /lake/gold/dim_location            (10 dòng)
      /lake/gold/dim_date                (7.670 dòng: 2005-01-01 .. 2025-12-31)
      /lake/gold/fact_weather_daily      (~76.700 dòng = 10 thành phố x 7.670 ngày, partition theo year)

Grain của fact: 1 dòng = 1 thành phố x 1 ngày (giờ VN). Khóa: (location_key, date_key)

Chạy: docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-jobs/silver_to_gold.py
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SILVER = "hdfs://namenode:8020/lake/silver/weather_hourly"
GOLD = "hdfs://namenode:8020/lake/gold"
DIM_LOCATION = f"{GOLD}/dim_location"
DIM_DATE = f"{GOLD}/dim_date"
FACT_DAILY = f"{GOLD}/fact_weather_daily"

FIRST_DATE, LAST_DATE = "2005-01-01", "2025-12-31"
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
    #   Câu hỏi tự kiểm tra: location_key (surrogate key) khác city (natural key) ở điểm nào,
    #   tại sao star schema thường join fact <-> dim bằng surrogate key?

    cities = spark.createDataFrame(CITIES, CITY_SCHEMA)
    elevations = silver.select(
        "city", F.col("elevation").cast("int").alias("elevation_m")
    ).distinct()

    return cities.join(elevations, on="city", how="left")


def build_dim_date(spark: SparkSession) -> DataFrame:
    """dim_date: date_key, full_date, year, quarter, month, day, day_of_week, season.

    Kết quả: 7.670 dòng (21 năm, 5 năm nhuận: 21*365 + 5). KHÔNG đọc từ silver: dim ngày được SINH ra.
    """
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
    #   Câu hỏi tự kiểm tra: vì sao date_key là int yyyyMMdd chứ không phải số thứ tự 1, 2, 3...?

    return (
        spark.sql(
            f"SELECT explode(sequence(DATE'{FIRST_DATE}', DATE'{LAST_DATE}', INTERVAL 1 DAY)) AS full_date"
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
    #   Câu hỏi tự kiểm tra: vì sao giữ thêm cột year trong fact dù dim_date đã có year?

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
    fact: DataFrame, dim_location: DataFrame, dim_date: DataFrame
) -> None:
    """Sai thì raise ValueError (gom hết lỗi rồi mới raise, giống bronze_to_silver)."""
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

    errors = []
    if row_check["total"] != 76700:
        errors.append(f"Lỗi: Không đủ 76.700 bản ghi hiện tại có: {row_check['total']}")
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
    #   Câu hỏi tự kiểm tra: dim dùng overwrite, fact dùng MERGE. Vì sao không overwrite luôn fact?
    #   (gợi ý: GĐ3 Airflow chạy daily, mỗi ngày chỉ có dữ liệu MỚI của 1 ngày)

    if not DeltaTable.isDeltaTable(spark, FACT_DAILY):
        df.write.format("delta").partitionBy("year").save(FACT_DAILY)
    else:
        DeltaTable.forPath(spark, FACT_DAILY).alias("t").merge(
            df.alias("s"),
            "t.location_key = s.location_key AND t.date_key = s.date_key AND t.year = s.year",
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def main() -> None:
    spark = (
        SparkSession.builder.appName("silver_to_gold")  # type: ignore
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.read.format("delta").load(SILVER)

    dim_location = build_dim_location(spark, silver)
    dim_date = build_dim_date(spark)
    fact = build_fact_daily(silver, dim_location)
    fact.cache()  # check_quality và write_fact cùng dùng

    check_quality(fact, dim_location, dim_date)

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
