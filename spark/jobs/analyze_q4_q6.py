"""GĐ5: trả lời câu hỏi 4–6 trên gold (star schema).

Câu hỏi:
  4. Các đợt mưa cực đoan (> 100 mm/ngày) xảy ra khi nào?
  5. Tháng nào bất thường nhất so với trung bình nhiều năm?
  6. Thành phố nào có thời tiết dễ chịu nhất quanh năm?

Chạy: docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-jobs/analyze_q4_q6.py
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

GOLD = "hdfs://namenode:8020/lake/gold"
DIM_LOCATION = f"{GOLD}/dim_location"
DIM_DATE = f"{GOLD}/dim_date"
FACT_DAILY = f"{GOLD}/fact_weather_daily"

FIRST_YEAR, LAST_YEAR = (
    2005,
    2025,
)  # chỉ năm đủ dữ liệu; bỏ các ngày lẻ của 2026 từ DAG daily

# Câu 4
EXTREME_RAIN_MM = 100.0

# Câu 6: "ngày dễ chịu"
COMFORT_TEMP_MEAN = (18.0, 28.0)  # nhiệt độ trung bình ngày trong khoảng này
COMFORT_TEMP_MAX = 32.0  # và không quá nóng buổi trưa
COMFORT_RAIN_MM = 5.0  # và mưa ít
GOOD_MONTH_PCT = 50.0  # tháng "dễ chịu" nếu >= 50% số ngày dễ chịu


def read_star(spark: SparkSession) -> DataFrame:
    """fact (FIRST_YEAR..LAST_YEAR) join dim_location + dim_date -> bảng phẳng.

    Cột cần: city_name, region, full_date, year, month, temp_min, temp_mean, temp_max, precipitation_sum
    """
    # TODO 1: giống TODO 1 của analyze_q1_q3.py, thêm:
    #   - lọc year trong [FIRST_YEAR, LAST_YEAR]
    #   - lấy thêm full_date từ dim_date (câu 4 cần ngày thật để xét các ngày liên tiếp)
    fact = spark.read.format("delta").load(FACT_DAILY)

    dim_location = (
        spark.read.format("delta")
        .load(DIM_LOCATION)
        .select("location_key", "city_name", "region")
    )
    dim_date = (
        spark.read.format("delta")
        .load(DIM_DATE)
        .select("date_key", "month", "full_date")
    )

    return (
        fact.join(F.broadcast(dim_location), on="location_key")
        .join(F.broadcast(dim_date), on="date_key")
        .filter(F.col("year").between(FIRST_YEAR, LAST_YEAR))
    )


def q4_extreme_rain(star: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Câu 4: mưa cực đoan.

    Trả về:
      episodes : mỗi dòng 1 ĐỢT mưa cực đoan = chuỗi ngày LIÊN TIẾP có mưa >= EXTREME_RAIN_MM ở 1 thành phố
                 cột: city_name, start_date, end_date, n_days, total_mm, max_mm; sắp total_mm giảm dần
      by_month : số NGÀY mưa cực đoan theo region x month; cột: region, month, n_days
    """
    # TODO 2: by_month — lọc ngày mưa cực đoan rồi groupBy region, month, đếm
    #
    # TODO 3: episodes — bài toán "gaps and islands" (hay gặp khi phỏng vấn SQL):
    #   - lọc ngày mưa cực đoan
    #   - rn = row_number() theo Window.partitionBy("city_name").orderBy("full_date")
    #   - grp = F.date_sub("full_date", rn)  -> các ngày LIÊN TIẾP cho cùng 1 giá trị grp
    #   - groupBy city_name, grp -> min/max full_date, count, sum, max
    #   (thử tự lập bảng 4 ngày 10, 11, 12, 20 với rn 1..4 để thấy vì sao grp giống nhau)
    by_month = (
        star.filter(F.col("precipitation_sum") >= EXTREME_RAIN_MM)
        .groupBy("region", "month")
        .agg(F.count("*").alias("n_days"))
    )

    w = Window.partitionBy("city_name").orderBy("full_date")

    episodes = (
        star.filter(F.col("precipitation_sum") >= EXTREME_RAIN_MM)
        .withColumn("rn", F.row_number().over(w))
        .withColumn("grp", F.date_sub("full_date", "rn"))
        .groupBy("city_name", "grp")
        .agg(
            F.min("full_date").alias("start_date"),
            F.max("full_date").alias("end_date"),
            F.count("*").alias("n_days"),
            F.round(F.sum("precipitation_sum"), 1).alias("total_mm"),
            F.max("precipitation_sum").alias("max_mm"),
        )
        .drop("grp")
    )
    return episodes.orderBy(F.desc("total_mm")), by_month


def q5_anomaly(star: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Câu 5: tháng bất thường nhất.

    Trả về:
      top_city : 10 tháng (thành phố x năm x tháng) lệch nhiều nhất so với "bình thường" của chính tháng đó
                 cột: city_name, year, month, temp_month, normal, anomaly, z_score; sắp |z_score| giảm dần
      national : trung bình anomaly 10 thành phố theo (year, month), 5 tháng nóng bất thường nhất
                 cột: year, month, anomaly
    """
    # TODO 4:
    #   - monthly: groupBy city_name, year, month -> temp_month = avg(temp_mean)
    #   - "bình thường" của (thành phố, tháng) = trung bình temp_month qua các năm
    #       -> dùng Window.partitionBy("city_name", "month") với F.avg và F.stddev
    #       (window giữ nguyên số dòng, khác groupBy; không cần join lại)
    #   - anomaly = temp_month - normal; z_score = anomaly / std
    #   - top_city: orderBy theo |z_score| giảm dần, limit 10; làm tròn 2 chữ số
    #
    # TODO 5: national — groupBy year, month trên kết quả có anomaly, avg(anomaly), lấy 5 tháng cao nhất
    #   Vì sao xếp theo z_score chứ không theo anomaly ở top_city? (gợi ý: Đà Lạt vs TP.HCM, tháng 1 vs tháng 5)

    w = Window.partitionBy("city_name", "month")
    anoms = (
        star.groupBy("city_name", "year", "month")
        .agg(
            F.avg("temp_mean").alias("temp_month"),
        )
        .withColumn("normal", F.avg("temp_month").over(w))
        .withColumn("anomaly", F.col("temp_month") - F.col("normal"))
        .withColumn(
            "z_score", F.round(F.col("anomaly") / F.stddev("temp_month").over(w), 2)
        )
        .orderBy(F.desc(F.abs("z_score")))
    )

    top_city = (
        anoms.limit(10)
        .withColumn("temp_month", F.round("temp_month", 2))
        .withColumn("normal", F.round("normal", 2))
        .withColumn("anomaly", F.round("anomaly", 2))
    )

    national = (
        anoms.groupBy("year", "month")
        .agg(
            F.round(F.avg("anomaly"), 2).alias("anomaly"),
        )
        .orderBy(F.desc("anomaly"))
        .limit(5)
    )

    return top_city, national


def q6_comfort(star: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Câu 6: thành phố dễ chịu nhất.

    Ngày dễ chịu: temp_mean trong COMFORT_TEMP_MEAN, temp_max <= COMFORT_TEMP_MAX,
                  precipitation_sum < COMFORT_RAIN_MM.
    Trả về:
      by_month : 120 dòng (10 thành phố x 12 tháng), cột: city_name, month, pct_comfort
      ranking  : 10 dòng, cột: city_name, pct_comfort (cả năm), n_good_months, best_month
                 sắp pct_comfort giảm dần
    """
    # TODO 6:
    #   - cờ is_comfort (boolean) theo định nghĩa trên
    #   - % ngày dễ chịu = avg(is_comfort.cast("int")) * 100   (vì sao avg của 0/1 ra tỉ lệ?)
    #   - by_month: groupBy city_name, month
    #   - ranking:
    #       pct_comfort cả năm: tính từ dữ liệu NGÀY (groupBy city_name)
    #       n_good_months, best_month: tính từ by_month (đếm tháng >= GOOD_MONTH_PCT; F.max_by("month", "pct_comfort"))
    #       rồi join 2 phần theo city_name
    daily = star.withColumn(
        "is_comfort",
        (F.col("temp_mean").between(COMFORT_TEMP_MEAN[0], COMFORT_TEMP_MEAN[1]))
        & (F.col("temp_max") <= COMFORT_TEMP_MAX)
        & (F.col("precipitation_sum") < COMFORT_RAIN_MM),
    )

    by_month = daily.groupBy("city_name", "month").agg(
        F.round(F.avg(F.col("is_comfort").cast("int")) * 100, 1).alias("pct_comfort")
    )

    ranking = (
        daily.groupBy("city_name")
        .agg(
            F.round(F.avg(F.col("is_comfort").cast("int")) * 100, 2).alias(
                "pct_comfort"
            )
        )
        .join(
            by_month.groupBy("city_name").agg(
                F.sum((F.col("pct_comfort") >= GOOD_MONTH_PCT).cast("int")).alias(
                    "n_good_months"
                ),
                F.max_by("month", "pct_comfort").alias("best_month"),
            ),
            on="city_name",
        )
        .orderBy(F.desc("pct_comfort"))
    )

    return by_month, ranking


def main() -> None:
    spark = (
        SparkSession.builder.appName("analyze_q4_q6")  # type: ignore
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    star = read_star(spark)
    star.cache()

    episodes, by_month = q4_extreme_rain(star)
    print(f"=== Câu 4: mưa cực đoan >= {EXTREME_RAIN_MM:.0f} mm/ngày ===")
    print(f"Số đợt: {episodes.count()}")
    episodes.show(10, truncate=False)
    by_month.groupBy("region").pivot("month", list(range(1, 13))).agg(
        F.first("n_days")
    ).na.fill(0).orderBy("region").show(truncate=False)

    top_city, national = q5_anomaly(star)
    print("=== Câu 5: tháng bất thường nhất ===")
    top_city.show(truncate=False)
    national.show(truncate=False)

    comfort_month, ranking = q6_comfort(star)
    print("=== Câu 6: thành phố dễ chịu nhất ===")
    ranking.show(truncate=False)
    comfort_month.groupBy("city_name").pivot("month", list(range(1, 13))).agg(
        F.first("pct_comfort")
    ).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
