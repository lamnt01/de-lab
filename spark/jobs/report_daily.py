"""GĐ3: báo cáo HTML cho 1 ngày D, đọc từ gold (star schema).

Vào : /lake/gold/fact_weather_daily + dim_location + dim_date
Ra  : /opt/data/reports/<D>.html   (= data/reports/ trên máy, đã gitignore)

Nội dung: mỗi thành phố 1 dòng — nhiệt độ min/TB/max, mưa, gió giật ngày D,
so với "bình thường" = trung bình cùng tháng giai đoạn 2005–2025, kèm cảnh báo:
    - nắng nóng: temp_max >= 35°C (cột is_hot_day đã có trong fact)
    - mưa to:    precipitation_sum >= 50 mm/ngày
    - lệch nhiệt: |temp_mean - bình thường| >= 3°C

Chạy tay (thử trước khi gắn vào DAG):
    docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-jobs/report_daily.py --date 2026-11-18

File HTML ghi ở driver: trong DAG driver chạy trong airflow-scheduler, chạy tay thì ở spark-master;
cả 2 container đều mount ./data vào /opt/data nên file luôn ra data/reports/ trên máy.
"""

import argparse
import html
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

GOLD = "hdfs://namenode:8020/lake/gold"
DIM_LOCATION = f"{GOLD}/dim_location"
DIM_DATE = f"{GOLD}/dim_date"
FACT_DAILY = f"{GOLD}/fact_weather_daily"
REPORT_DIR = Path("/opt/data/reports")

NORMAL_FIRST_YEAR, NORMAL_LAST_YEAR = 2005, 2025  # giai đoạn tính "bình thường"
HEAVY_RAIN_MM = 50.0
ANOMALY_C = 3.0
N_CITIES = 10


def read_day(spark: SparkSession, day: date) -> DataFrame:
    """Fact ngày D join dim_location -> 10 dòng."""
    # TODO 1:
    #   - fact: spark.read.format("delta").load(FACT_DAILY)
    #       lọc year == day.year (partition pruning) VÀ date_key == ngày D dạng int yyyymmdd
    #       (gợi ý: int(day.strftime("%Y%m%d")))
    #   - dim_location: đọc DIM_LOCATION, chỉ lấy location_key, city_name, region
    #   - join theo location_key
    #   - giữ: location_key, city_name, region, temp_min, temp_mean, temp_max,
    #          precipitation_sum, wind_max, is_hot_day

    fact = (
        spark.read.format("delta")
        .load(FACT_DAILY)
        .filter(
            (F.col("year") == day.year)
            & (F.col("date_key") == int(day.strftime("%Y%m%d")))
        )
    )

    dim_location = (
        spark.read.format("delta")
        .load(DIM_LOCATION)
        .select("location_key", "city_name", "region")
    )

    return fact.join(dim_location, on="location_key").select(
        "location_key",
        "city_name",
        "region",
        "temp_min",
        "temp_mean",
        "temp_max",
        "precipitation_sum",
        "wind_max",
        "is_hot_day",
    )


def read_normals(spark: SparkSession, month: int) -> DataFrame:
    """'Bình thường' của tháng `month` cho mỗi thành phố, tính trên NORMAL_FIRST_YEAR..NORMAL_LAST_YEAR."""
    # TODO 2:
    #   - fact lọc year trong [NORMAL_FIRST_YEAR, NORMAL_LAST_YEAR]
    #   - lấy tháng từ dim_date: join theo date_key, lọc dim_date.month == month
    #       (fact không có cột month — đây là lý do có dim_date trong star schema)
    #   - groupBy location_key, agg:
    #       normal_temp_mean   = trung bình temp_mean          (làm tròn 1 chữ số)
    #       normal_precip      = trung bình precipitation_sum  (mm/ngày, làm tròn 1)
    #   Kết quả: 10 dòng
    #   Cẩn thận: cả fact và dim_date đều có cột `year` -> join xong select/lọc sẽ bị
    #   "ambiguous". Cách tránh: chỉ select date_key, month từ dim_date trước khi join.

    fact = (
        spark.read.format("delta")
        .load(FACT_DAILY)
        .filter(F.col("year").between(NORMAL_FIRST_YEAR, NORMAL_LAST_YEAR))
    )

    dim_date = (
        spark.read.format("delta")
        .load(DIM_DATE)
        .filter(F.col("month") == month)
        .select("date_key", "month")
    )

    return (
        fact.join(dim_date, on="date_key")
        .groupBy("location_key")
        .agg(
            F.round(F.avg("temp_mean"), 1).alias("normal_temp_mean"),
            F.round(F.avg("precipitation_sum"), 1).alias("normal_precip"),
        )
    )


def build_report(day_df: DataFrame, normals: DataFrame) -> DataFrame:
    """Ghép ngày D với bình thường, tính độ lệch + cờ cảnh báo."""
    # TODO 3:
    #   - join day_df với normals theo location_key (left: thiếu normal vẫn giữ dòng)
    #   - temp_anomaly = round(temp_mean - normal_temp_mean, 1)
    #   - heavy_rain   = precipitation_sum >= HEAVY_RAIN_MM
    #   - big_anomaly  = abs(temp_anomaly) >= ANOMALY_C
    #   - sắp xếp theo location_key (Bắc -> Nam như dim_location)
    return (
        day_df.join(normals, on="location_key", how="left")
        .withColumn(
            "temp_anomaly", F.round(F.col("temp_mean") - F.col("normal_temp_mean"), 1)
        )
        .withColumn("heavy_rain", F.col("precipitation_sum") >= HEAVY_RAIN_MM)
        .withColumn("big_anomaly", F.abs(F.col("temp_anomaly")) >= ANOMALY_C)
        .orderBy("location_key")
    )


def check_quality(rows: list[Row], day: date) -> None:
    """Báo cáo phải đủ 10 thành phố, nếu không thì DAG fail (đừng xuất báo cáo thiếu)."""
    # TODO 4: len(rows) != N_CITIES -> raise ValueError(...) có ghi rõ ngày và số dòng
    #   (vd gold chưa có ngày D vì silver_to_gold chưa chạy)
    if len(rows) != N_CITIES:
        raise ValueError(
            f"Báo cáo ngày {day}: có {len(rows)}/{N_CITIES} thành phố trong gold "
            "-> kiểm tra silver_to_gold --date đã chạy cho ngày này chưa"
        )


# ---------------- Phần dưới: dựng HTML từ list[Row] (Python thuần, không phải Spark) ----------------

CSS = """
body { font-family: system-ui, sans-serif; margin: 2rem; color: #1f2933; }
h1 { font-size: 1.4rem; margin-bottom: .25rem; }
p.meta { color: #616e7c; margin-top: 0; }
table { border-collapse: collapse; width: 100%; font-size: .92rem; }
th, td { padding: .45rem .6rem; border-bottom: 1px solid #e4e7eb; text-align: right; }
th:first-child, td:first-child, th:nth-child(2), td:nth-child(2) { text-align: left; }
th { background: #f5f7fa; }
.hot { color: #c62828; font-weight: 600; }
.cold { color: #1565c0; font-weight: 600; }
.badge { display: inline-block; padding: 0 .4rem; border-radius: 4px; font-size: .8rem; margin-right: .2rem; }
.b-hot { background: #ffebee; color: #c62828; }
.b-rain { background: #e3f2fd; color: #1565c0; }
.b-anom { background: #fff8e1; color: #8d6e00; }
"""


def fmt(value, digits: int = 1) -> str:
    return "–" if value is None else f"{value:.{digits}f}"


def render_html(rows: list[Row], day: date) -> str:
    alerts = 0
    body = []
    for r in rows:
        badges = []
        if r["is_hot_day"]:
            badges.append('<span class="badge b-hot">Nắng nóng</span>')
        if r["heavy_rain"]:
            badges.append('<span class="badge b-rain">Mưa to</span>')
        if r["big_anomaly"]:
            badges.append('<span class="badge b-anom">Lệch nhiệt</span>')
        alerts += bool(badges)

        anomaly = r["temp_anomaly"]
        anomaly_cls = "" if anomaly is None else ("hot" if anomaly > 0 else "cold")
        sign = "+" if anomaly is not None and anomaly > 0 else ""
        body.append(
            "<tr>"
            f"<td>{html.escape(r['city_name'])}</td>"
            f"<td>{html.escape(r['region'])}</td>"
            f"<td>{fmt(r['temp_min'])}</td>"
            f"<td>{fmt(r['temp_mean'])}</td>"
            f"<td>{fmt(r['temp_max'])}</td>"
            f"<td>{fmt(r['normal_temp_mean'])}</td>"
            f'<td class="{anomaly_cls}">{sign}{fmt(anomaly)}</td>'
            f"<td>{fmt(r['precipitation_sum'])}</td>"
            f"<td>{fmt(r['normal_precip'])}</td>"
            f"<td>{fmt(r['wind_max'], 0)}</td>"
            f"<td>{''.join(badges) or '–'}</td>"
            "</tr>"
        )

    # timezone.utc thay vì datetime.UTC: driver chạy Python 3.10, UTC mới có từ 3.11
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")  # noqa: UP017
    return f"""<!doctype html>
<html lang="vi">
<head>
<meta charset="utf-8">
<title>Thời tiết {day.isoformat()}</title>
<style>{CSS}</style>
</head>
<body>
<h1>Thời tiết 10 thành phố – ngày {day.strftime("%d/%m/%Y")}</h1>
<p class="meta">{alerts}/{len(rows)} thành phố có cảnh báo ·
"bình thường" = trung bình tháng {day.month} giai đoạn {NORMAL_FIRST_YEAR}–{NORMAL_LAST_YEAR} ·
nguồn Open-Meteo ERA5 · tạo lúc {generated}</p>
<table>
<thead><tr>
<th>Thành phố</th><th>Miền</th><th>Min °C</th><th>TB °C</th><th>Max °C</th>
<th>TB bình thường</th><th>Lệch °C</th><th>Mưa mm</th><th>Mưa bình thường</th>
<th>Gió giật km/h</th><th>Cảnh báo</th>
</tr></thead>
<tbody>
{chr(10).join(body)}
</tbody>
</table>
</body>
</html>
"""


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="gold -> báo cáo HTML 1 ngày")
    p.add_argument(
        "--date", type=date.fromisoformat, required=True, help="ngày D, YYYY-MM-DD"
    )
    return p.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("report_daily")  # type: ignore
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    day_df = read_day(spark, args.date)
    normals = read_normals(spark, args.date.month)
    # 10 dòng -> collect() về driver an toàn (đừng làm vậy với bảng lớn)
    rows = build_report(day_df, normals).collect()
    check_quality(rows, args.date)

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    out = REPORT_DIR / f"{args.date.isoformat()}.html"
    out.write_text(render_html(rows, args.date), encoding="utf-8")
    print(f"Đã ghi {out} ({len(rows)} thành phố)")

    spark.stop()


if __name__ == "__main__":
    main()
