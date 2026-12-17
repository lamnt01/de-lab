"""GĐ5: kiểm tra chất lượng dữ liệu (data quality) trên silver + gold, lưu kết quả thành bảng.

Khác check_quality() trong bronze_to_silver / silver_to_gold:
  - check_quality: "cổng" ngay trong job, chỉ xét phần vừa ghi, sai thì job fail, không lưu lại gì
  - dq_checks    : quét TOÀN BỘ bảng sau khi ghi, đối chiếu giữa các tầng, kiểm tra độ tươi,
                   lưu mọi kết quả vào /lake/gold/dq_results (append) -> xem được lịch sử chất lượng theo thời gian
(Cùng ý tưởng với dbt tests, Great Expectations, AWS Deequ.)

Mỗi check trả về 1 dòng kết quả: check, table, severity, observed, expected, passed.
  severity ERROR: sai thì job exit 1 (Airflow đánh dấu task fail)
  severity WARN : chỉ ghi nhận

Chạy: docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-jobs/dq_checks.py
Xem lịch sử: SELECT * FROM delta.`hdfs://namenode:8020/lake/gold/dq_results` ORDER BY run_at DESC
"""

import sys
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SILVER = "hdfs://namenode:8020/lake/silver/weather_hourly"
GOLD = "hdfs://namenode:8020/lake/gold"
DIM_LOCATION = f"{GOLD}/dim_location"
DIM_DATE = f"{GOLD}/dim_date"
FACT_DAILY = f"{GOLD}/fact_weather_daily"
DQ_RESULTS = f"{GOLD}/dq_results"

FIRST_YEAR, LAST_YEAR = 2005, 2025  # năm phải đủ ngày (backfill)
FIRST_DATE_KEY = 20050101  # ngày đầu chỉ có 17 giờ (dữ liệu gốc theo UTC)
FRESHNESS_DAYS = 9  # DAG daily lấy D = ds - 7, chạy sau 1 ngày -> dữ liệu mới nhất cách hôm nay ~8 ngày

# Khoảng giá trị hợp lý cho Việt Nam
TEMP_RANGE = (-10.0, 45.0)
PRECIP_RANGE = (0.0, 500.0)
WIND_RANGE = (0.0, 250.0)

ERROR, WARN = "ERROR", "WARN"


def result(
    check: str, table: str, severity: str, observed, expected, passed: bool
) -> dict:
    return {
        "check": check,
        "table": table,
        "severity": severity,
        "observed": str(observed),
        "expected": str(expected),
        "passed": bool(passed),
    }


def check_unique_key(fact: DataFrame) -> dict:
    """Không trùng khóa (location_key, date_key)."""
    # TODO 1: đếm tổng số dòng và số khóa distinct trong 1 lần agg
    #   observed = số dòng bị trùng (total - distinct), expected = 0, severity ERROR

    row = fact.agg(
        F.count("*").alias("total"),
        F.count_distinct("location_key", "date_key").alias("distinct"),
    ).first()

    observed = row["total"] - row["distinct"]  # type: ignore
    return result("unique_key", "fact_weather_daily", ERROR, observed, 0, observed == 0)


def check_completeness(fact: DataFrame) -> dict:
    """Mỗi thành phố, mỗi năm trong [FIRST_YEAR, LAST_YEAR] đã có dữ liệu phải đủ 365/366 ngày."""
    # TODO 2:
    #   - groupBy location_key, year -> n_days
    #   - số ngày mong đợi của năm: F.datediff(F.make_date(year + 1, 1, 1), F.make_date(year, 1, 1))
    #   - observed = số cặp (thành phố, năm) thiếu ngày, expected = 0, severity ERROR

    observed = (
        fact.groupBy("location_key", "year")
        .agg(
            F.count("*").alias("n_day"),
        )
        .withColumn(
            "expected_days",
            F.datediff(
                F.make_date((F.col("year") + 1), F.lit(1), F.lit(1)),
                F.make_date(F.col("year"), F.lit(1), F.lit(1)),
            ),
        )
        .filter(
            F.col("year").between(FIRST_YEAR, LAST_YEAR)
            & (F.col("n_day") != F.col("expected_days"))
        )
        .count()
    )

    return result(
        "completeness", "fact_weather_daily", ERROR, observed, 0, observed == 0
    )


def check_year_coverage(fact: DataFrame) -> dict:
    """Đủ cả LAST_YEAR - FIRST_YEAR + 1 năm chưa (backfill xong chưa)."""
    # TODO 3: số năm distinct trong [FIRST_YEAR, LAST_YEAR]; severity WARN
    row = (
        fact.filter(F.col("year").between(FIRST_YEAR, LAST_YEAR))
        .agg(F.count_distinct("year").alias("n_years"))
        .first()
    )
    observed = row["n_years"] - (LAST_YEAR - FIRST_YEAR + 1)  # type: ignore
    return result(
        "year_coverage", "fact_weather_daily", WARN, observed, 0, observed == 0
    )


def check_valid_values(fact: DataFrame) -> dict:
    """Giá trị trong khoảng hợp lý + temp_min <= temp_mean <= temp_max + n_hours = 24 (trừ FIRST_DATE_KEY)."""
    # TODO 4: đếm số dòng vi phạm ÍT NHẤT 1 điều kiện (gộp bằng |), severity ERROR
    #   Gợi ý: viết điều kiện "hợp lệ" rồi lấy ~ (phủ định); cột null cũng phải tính là vi phạm
    #   -> F.coalesce(điều_kiện_hợp_lệ, F.lit(False))
    row = fact.agg(
        F.sum(
            (
                ~F.coalesce(
                    F.col("temp_min").between(TEMP_RANGE[0], TEMP_RANGE[1])
                    & F.col("temp_mean").between(TEMP_RANGE[0], TEMP_RANGE[1])
                    & F.col("temp_max").between(TEMP_RANGE[0], TEMP_RANGE[1])
                    & F.col("temp_mean").between(F.col("temp_min"), F.col("temp_max"))
                    & F.col("precipitation_sum").between(
                        PRECIP_RANGE[0], PRECIP_RANGE[1]
                    )
                    & F.col("wind_max").between(WIND_RANGE[0], WIND_RANGE[1])
                    & (
                        (F.col("n_hours") == 24) | (F.col("date_key") == FIRST_DATE_KEY)
                    ),
                    F.lit(False),
                )
            ).cast("int")
        ).alias("invalid_row")
    ).first()

    observed = row["invalid_row"]  # type: ignore
    return result(
        "valid_values", "fact_weather_daily", ERROR, observed, 0, observed == 0
    )


def check_referential_integrity(
    fact: DataFrame, dim_location: DataFrame, dim_date: DataFrame
) -> dict:
    """Mọi khóa trong fact đều có trong dim."""
    # TODO 5: left_anti với từng dim, observed = tổng số dòng mồ côi, severity ERROR
    row_location = fact.join(dim_location, on="location_key", how="left_anti").count()
    row_date = fact.join(dim_date, on="date_key", how="left_anti").count()

    observed = row_location + row_date

    return result(
        "referential_integrity", "fact_weather_daily", ERROR, observed, 0, observed == 0
    )


def check_silver_gold_reconcile(silver: DataFrame, fact: DataFrame) -> dict:
    """Số (thành phố, ngày) ở silver phải bằng số dòng fact (không mất / thừa ngày khi lên gold)."""
    # TODO 6: silver countDistinct("city", "date_local") so với fact.count(); severity ERROR
    row_silver = silver.agg(
        F.count_distinct("city", "date_local").alias("n_row")
    ).first()
    row_fact = fact.count()

    observed = row_fact - row_silver["n_row"]  # type: ignore

    return result(
        "silver_gold_reconcile", "fact_weather_daily", ERROR, observed, 0, observed == 0
    )


def check_freshness(dim_date: DataFrame, fact: DataFrame) -> dict:
    """Ngày mới nhất trong fact không cũ hơn FRESHNESS_DAYS (DAG daily còn chạy không)."""
    # TODO 7:
    #   - lấy max(full_date) của fact (join dim_date theo date_key)
    #   - observed = số ngày từ đó tới hôm nay (F.datediff(F.current_date(), ...))
    #   - passed khi observed <= FRESHNESS_DAYS, severity WARN
    row = (
        fact.join(dim_date, on="date_key")
        .agg(
            F.max("full_date").alias("max_date"),
        )
        .withColumn("observed", F.datediff(F.current_date(), F.col("max_date")))
        .first()
    )

    return result(
        "freshness",
        "fact_weather_daily",
        WARN,
        row["observed"],  # type: ignore
        f"<= {FRESHNESS_DAYS}",
        row["observed"] <= FRESHNESS_DAYS,  # type: ignore
    )


def main() -> None:
    spark = (
        SparkSession.builder.appName("dq_checks")  # type: ignore
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.read.format("delta").load(SILVER)
    fact = spark.read.format("delta").load(FACT_DAILY).cache()
    dim_location = spark.read.format("delta").load(DIM_LOCATION)
    dim_date = spark.read.format("delta").load(DIM_DATE)

    results = [
        check_unique_key(fact),
        check_completeness(fact),
        check_year_coverage(fact),
        check_valid_values(fact),
        check_referential_integrity(fact, dim_location, dim_date),
        check_silver_gold_reconcile(silver, fact),
        check_freshness(dim_date, fact),
    ]

    run_at = datetime.now(timezone.utc)  # noqa: UP017
    df = spark.createDataFrame([{**r, "run_at": run_at} for r in results])
    df.select(
        "run_at", "check", "table", "severity", "observed", "expected", "passed"
    ).write.format("delta").mode("append").save(DQ_RESULTS)
    df.select("check", "severity", "observed", "expected", "passed").show(
        truncate=False
    )

    failed = [r["check"] for r in results if r["severity"] == ERROR and not r["passed"]]
    if failed:
        print(f"DQ ERROR: {failed}")
        sys.exit(1)
    print("DQ OK (các WARN nếu có xem bảng trên)")
    spark.stop()


if __name__ == "__main__":
    main()
