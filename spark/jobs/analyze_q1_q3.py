"""GĐ5 – Phân tích: trả lời câu hỏi 1–3 trên gold (star schema).

Vào : /lake/gold/fact_weather_daily   (1 dòng = 1 thành phố x 1 ngày, 76.700 dòng)
      /lake/gold/dim_location         (10 dòng: city, city_name, region...)
      /lake/gold/dim_date             (7.670 dòng: year, month, season...)
Ra  : in kết quả ra màn hình (show). GĐ3 sẽ ghi kết quả thành bảng và sinh báo cáo HTML.

Câu hỏi:
  1. Mỗi thành phố đã nóng lên bao nhiêu °C trong 20 năm?
  2. Số ngày nắng nóng >= 35°C mỗi năm có xu hướng tăng không?
  3. Mùa mưa ba miền Bắc – Trung – Nam lệch nhau thế nào?

Chạy: docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-jobs/analyze_q1_q3.py
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

GOLD = "hdfs://namenode:8020/lake/gold"
DIM_LOCATION = f"{GOLD}/dim_location"
DIM_DATE = f"{GOLD}/dim_date"
FACT_DAILY = f"{GOLD}/fact_weather_daily"

# Câu 1: so sánh trung bình 5 năm đầu với 5 năm cuối (1 năm lẻ dễ bị nhiễu: El Niño, La Niña...)
EARLY_YEARS = (2005, 2009)
LATE_YEARS = (2021, 2025)

# Câu 3: tháng mưa = tháng có lượng mưa trung bình >= 100 mm (ngưỡng hay dùng trong khí hậu học VN)
RAINY_MONTH_MM = 100.0


def read_star(spark: SparkSession) -> DataFrame:
    """Join fact với 2 dim -> bảng "phẳng" dùng chung cho cả 3 câu hỏi.

    Kết quả: 76.700 dòng; ngoài các cột của fact có thêm city_name, region (dim_location) và month (dim_date).
    """
    # TODO 1:
    #   - Đọc 3 bảng Delta: spark.read.format("delta").load(...)
    #   - fact JOIN dim_location theo location_key, JOIN dim_date theo date_key
    #     Chỉ select các cột cần từ dim (city_name, region / month) để không bị trùng tên cột "year"
    #     (fact và dim_date đều có year -> join xong gọi F.col("year") sẽ lỗi AMBIGUOUS_REFERENCE)
    #   - Dim nhỏ -> F.broadcast(...) để Spark không phải shuffle fact
    #   - GĐ5: fact giờ có thêm vài ngày 2026 từ DAG daily -> lọc year trong [2005, 2025]
    #   Tự kiểm tra: count() vẫn là 76.700? Nếu nhiều hơn -> join bị nhân dòng (khóa dim trùng);
    #   ít hơn -> có khóa trong fact không tìm thấy ở dim (inner join làm rơi dòng).
    fact = spark.read.format("delta").load(FACT_DAILY)
    dim_location = (
        spark.read.format("delta")
        .load(DIM_LOCATION)
        .select("location_key", "city_name", "region")
    )
    dim_date = spark.read.format("delta").load(DIM_DATE).select("date_key", "month")

    return (
        fact.join(F.broadcast(dim_location), on="location_key")
        .join(F.broadcast(dim_date), on="date_key")
        .filter(F.col("year").between(EARLY_YEARS[0], LATE_YEARS[1]))
    )


def q1_warming(star: DataFrame) -> DataFrame:
    """Câu 1: mỗi thành phố nóng lên bao nhiêu °C?

    Kết quả: 10 dòng, cột: city_name, region, temp_early, temp_late, delta_c, slope_c_per_decade
      - temp_early / temp_late: nhiệt độ trung bình năm, lấy trung bình trên EARLY_YEARS / LATE_YEARS
      - delta_c = temp_late - temp_early
      - slope_c_per_decade: độ dốc hồi quy tuyến tính (nhiệt độ năm theo year) x 10
    Sắp xếp: delta_c giảm dần.
    """
    # TODO 2:
    #   Bước 1 – gom về grain thành phố x năm (210 dòng):
    #     groupBy("city_name", "region", "year").agg(F.avg("temp_mean").alias("temp_year"))
    #   Bước 2 – trung bình 5 năm đầu / cuối, trong CÙNG 1 lần groupBy("city_name", "region"):
    #     dùng "trung bình có điều kiện": F.avg(F.when(điều_kiện, F.col("temp_year")))
    #     -> F.when không có otherwise trả về NULL, và avg BỎ QUA NULL, nên chỉ tính các năm thỏa điều kiện
    #     Điều kiện khoảng năm: F.col("year").between(a, b)
    #   Bước 3 – độ dốc: F.regr_slope(y, x) = hệ số góc đường thẳng y = a*x + b (đơn vị °C/năm)
    #     -> nhân 10 để ra °C/thập kỷ (đơn vị hay gặp trong báo cáo khí hậu)
    #   Bước 4 – delta_c: KHÔNG tính trong cùng agg với temp_early/temp_late
    #     (alias trong agg chưa tồn tại khi agg đang chạy) -> .withColumn sau agg
    #   Làm tròn 2 chữ số: F.round(..., 2)

    b1 = star.groupBy("city_name", "region", "year").agg(
        F.avg("temp_mean").alias("temp_year")
    )

    b2 = b1.groupBy("city_name", "region").agg(
        F.round(
            F.avg(
                F.when(
                    F.col("year").between(EARLY_YEARS[0], EARLY_YEARS[1]),
                    F.col("temp_year"),
                )
            ),
            2,
        ).alias("temp_early"),
        F.round(
            F.avg(
                F.when(
                    F.col("year").between(LATE_YEARS[0], LATE_YEARS[1]),
                    F.col("temp_year"),
                )
            ),
            2,
        ).alias("temp_late"),
        F.round(F.regr_slope("temp_year", "year") * 10, 2).alias("slope_c_per_decade"),
    )
    return b2.withColumn(
        "delta_c", F.round(F.col("temp_late") - F.col("temp_early"), 2)
    ).orderBy(F.desc("delta_c"))


def q2_hot_days(star: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Câu 2: số ngày nắng nóng (temp_max >= 35°C, cột is_hot_day) mỗi năm có tăng không?

    Trả về 2 DataFrame:
      per_year : 210 dòng (10 thành phố x 21 năm), cột: city_name, year, n_hot_days
      trend    : 10 dòng, cột: city_name, hot_early, hot_late, slope_days_per_decade
                 (hot_early / hot_late = số ngày nóng trung bình mỗi năm trong EARLY_YEARS / LATE_YEARS)
                 Sắp xếp: slope_days_per_decade giảm dần.
    """
    # TODO 3:
    #   per_year:
    #     - Đếm ngày nóng: F.sum(F.col("is_hot_day").cast("int"))
    #       KHÔNG dùng F.count("is_hot_day") -> count đếm mọi giá trị khác NULL, kể cả false -> ra 365
    #     - Thành phố không có ngày nào >= 35°C (Đà Lạt) vẫn phải có dòng với n_hot_days = 0
    #       -> vì đếm bằng sum trên dữ liệu đủ ngày nên tự có; nghĩ xem nếu filter(is_hot_day) trước
    #          rồi count thì Đà Lạt sẽ ra sao?
    #   trend: tái dùng kỹ thuật ở TODO 2 (avg có điều kiện + regr_slope) trên per_year

    per_year = star.groupBy("city_name", "year").agg(
        F.sum(F.col("is_hot_day").cast("int")).alias("n_hot_days")
    )

    trend = per_year.groupBy("city_name").agg(
        F.round(
            F.avg(
                F.when(
                    F.col("year").between(EARLY_YEARS[0], EARLY_YEARS[1]),
                    F.col("n_hot_days"),
                )
            ),
            2,
        ).alias("hot_early"),
        F.round(
            F.avg(
                F.when(
                    F.col("year").between(LATE_YEARS[0], LATE_YEARS[1]),
                    F.col("n_hot_days"),
                )
            ),
            2,
        ).alias("hot_late"),
        F.round(F.regr_slope("n_hot_days", "year") * 10, 2).alias(
            "slope_days_per_decade"
        ),
    )

    return per_year, trend.withColumn(
        "delta_hot", F.round(F.col("hot_late") - F.col("hot_early"), 2)
    ).orderBy(F.desc("slope_days_per_decade"))


def q3_rainy_season(star: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Câu 3: mùa mưa ba miền lệch nhau thế nào?

    Trả về 2 DataFrame:
      monthly : 36 dòng (3 miền x 12 tháng), cột: region, month, rain_mm
                rain_mm = tổng lượng mưa của 1 tháng, trung bình qua các năm và các thành phố trong miền
      season  : 3 dòng, cột: region, rainy_months, peak_month, peak_rain_mm
                rainy_months: danh sách tháng có rain_mm >= RAINY_MONTH_MM, sắp xếp tăng dần (vd [5, 6, 7, 8, 9])
                peak_month  : tháng mưa nhiều nhất của miền
    """
    # TODO 4:
    #   monthly – 2 bước gom, ĐỪNG avg thẳng precipitation_sum theo (region, month):
    #     Bước 1: sum theo (region, city_name, year, month) -> tổng mưa 1 tháng của 1 thành phố
    #     Bước 2: avg theo (region, month)
    #   season:
    #     - rainy_months: F.array_sort(F.collect_list(F.when(điều_kiện, F.col("month"))))
    #       (collect_list bỏ qua NULL, giống avg ở TODO 2)
    #     - peak_month (cần: from pyspark.sql.window import Window):
    #       Window.partitionBy("region").orderBy(F.desc("rain_mm")) + F.row_number() == 1
    #       rồi join với phần rainy_months theo region
    #       (cách khác: F.max_by("month", "rain_mm") trong cùng 1 agg -> gọn hơn, thử cả hai)
    #   Điều đó nói gì về việc chọn cột để gom nhóm?
    monthly = (
        star.groupBy("region", "city_name", "year", "month")
        .agg(F.round(F.sum("precipitation_sum"), 1).alias("rain_month"))
        .groupBy("region", "month")
        .agg(F.round(F.avg("rain_month"), 1).alias("rain_mm"))
    )

    season = monthly.groupBy("region").agg(
        F.array_sort(
            F.collect_list(F.when(F.col("rain_mm") >= RAINY_MONTH_MM, F.col("month")))
        ).alias("rainy_months"),
        F.max_by("month", "rain_mm").alias("peak_month"),
        F.max("rain_mm").alias("peak_rain_mm"),
    )

    return monthly, season


def main() -> None:
    spark = (
        SparkSession.builder.appName("analyze_q1_q3")  # type: ignore
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    star = read_star(spark)
    star.cache()  # 3 câu hỏi cùng đọc -> không join lại 3 lần

    print("=== Câu 1: mức nóng lên (°C) ===")
    q1_warming(star).show(truncate=False)

    per_year, trend = q2_hot_days(star)
    print("=== Câu 2: số ngày nắng nóng >= 35°C ===")
    trend.show(truncate=False)
    per_year.filter(F.col("city_name") == "Hà Nội").orderBy("year").show(21)

    monthly, season = q3_rainy_season(star)
    print("=== Câu 3: mùa mưa theo miền ===")
    season.show(truncate=False)
    # TODO 5 (nhỏ): in monthly dạng bảng 3 miền x 12 tháng cho dễ đọc
    #   Gợi ý: monthly.groupBy("region").pivot("month", list(range(1, 13))).agg(F.first("rain_mm"))
    #   (truyền sẵn danh sách giá trị pivot -> Spark không phải chạy thêm 1 job để tìm giá trị distinct)
    monthly.groupBy("region").pivot("month", list(range(1, 13))).agg(
        F.first("rain_mm")
    ).orderBy("region").show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
