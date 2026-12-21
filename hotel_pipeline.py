from logging import getLogger
from pathlib import Path
from csv import writer as csv_writer, reader

from pyspark.sql import SparkSession

from .const import DATA, OUTPUT, SCHEMAS

logger = getLogger(__name__)


def prepare(spark, folder):
    for name, schema in SCHEMAS.items():
        frame = spark.read.csv(
            str(DATA / f"{name}.csv"),
            schema=schema,
            header=True,
            enforceSchema=False,
            mode="FAILFAST",
        )
        frame.createOrReplaceTempView(name)

    enriched = spark.sql("""
        WITH joined AS (
            SELECT *, weekend_nights + week_nights AS total_nights,
                make_date(year, month, date) AS booking_date,
                n_adults + n_children AS total_guests,
                n_adults * price_per_adult + n_children * price_per_child AS meal_cost_per_night,
                CASE WHEN status = 'Canceled' THEN 1 ELSE 0 END AS is_canceled,
                CASE WHEN status = 'Not_Canceled' THEN 1 ELSE 0 END AS is_not_canceled
            FROM bookings JOIN clients USING (client_ID)
            JOIN meal_plans USING (meal_plan_id) JOIN room_types USING (room_type_id)
        )
        SELECT *, date_add(booking_date, lead_time) AS checkin_date,
            date_add(booking_date, lead_time + total_nights) AS checkout_date,
            (avg_room_price + meal_cost_per_night + car_parking_space) * total_nights
                AS total_revenue,
            date_format(booking_date, 'yyyy-MM') AS year_month
        FROM joined
    """).cache()

    n = spark.table("bookings").count()
    if not n or enriched.count() != n or enriched.select("ID").distinct().count() != n:
        raise ValueError("Нарушена уникальность или полнота бронирований")

    enriched.write.mode("overwrite").parquet(str(folder / "prepared"))
    enriched.unpersist()


def stay(sql):
    sql("""SELECT year, month, year_month, avg(total_nights) AS avg_nights
           FROM confirmed GROUP BY year, month, year_month""").createOrReplaceTempView(
        "monthly"
    )

    yield "monthly", sql("""
        SELECT *, avg(avg_nights) OVER (
            PARTITION BY year ORDER BY month RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS moving_avg_3m FROM monthly ORDER BY year, month
    """)

    yield "extremes", sql("""
        SELECT 'max' AS extreme, * FROM monthly WHERE avg_nights = (SELECT max(avg_nights) FROM monthly)
        UNION ALL
        SELECT 'min', * FROM monthly WHERE avg_nights = (SELECT min(avg_nights) FROM monthly)
        ORDER BY extreme, year_month
    """)

    yield "rooms", sql("""SELECT room_type, avg(total_nights) AS avg_nights
                          FROM confirmed GROUP BY room_type ORDER BY room_type""")


def cancellations(sql):
    yield "top3", sql("""
        SELECT month, count(*) AS bookings, sum(is_canceled) AS cancellations,
               100.0 * sum(is_canceled) / count(*) AS canceled_pct
        FROM enriched WHERE year = 2025 GROUP BY month
        ORDER BY canceled_pct DESC, month LIMIT 3
    """)


def lead(sql):
    yield "monthly", sql("""SELECT year, month, avg(lead_time) AS avg_days
                            FROM confirmed GROUP BY year, month ORDER BY year, month""")

    yield "segments", sql("""
        SELECT market_segment, count(*) AS bookings, avg(lead_time) AS avg_days,
               min(lead_time) AS min_days, max(lead_time) AS max_days,
               median(lead_time) AS median_days, stddev_pop(lead_time) AS std_days
        FROM confirmed GROUP BY market_segment ORDER BY market_segment
    """)


def revenue(sql):
    yield "monthly", sql("""SELECT year, month, avg(total_revenue) AS avg_revenue
                            FROM confirmed GROUP BY year, month ORDER BY year, month""")

    yield "pivot", sql("""
        WITH source AS (
            SELECT cast(year AS string) AS period, month, total_revenue FROM confirmed
            UNION ALL SELECT 'Total', month, total_revenue FROM confirmed
        ), wide AS (
            SELECT * FROM source PIVOT (
                avg(total_revenue) FOR month IN (1,2,3,4,5,6,7,8,9,10,11,12)
            )
        )
        SELECT * FROM wide JOIN (
            SELECT period, avg(total_revenue) AS overall_avg FROM source GROUP BY period
        ) USING (period) ORDER BY period
    """)


def repeat(sql):
    sql("""SELECT * FROM confirmed WHERE repeated_guest = 1""").createOrReplaceTempView(
        "regulars"
    )
    stats = sql("""
        SELECT *, 100.0 * repeat_revenue / hotel_revenue AS repeat_pct FROM (
            SELECT count(*) AS repeat_bookings, sum(total_revenue) AS repeat_revenue,
                   avg(total_revenue) AS mean_revenue, median(total_revenue) AS median_revenue
            FROM regulars HAVING count(*) > 0
        ) CROSS JOIN (SELECT sum(total_revenue) AS hotel_revenue FROM confirmed)
    """)

    stats.createOrReplaceTempView("stats")

    yield "summary", stats

    yield "top5", sql("""
        SELECT ID, client_ID, total_revenue,
               100.0 * total_revenue / repeat_revenue AS repeat_share_pct,
               100.0 * total_revenue / hotel_revenue AS hotel_share_pct,
               total_revenue - mean_revenue AS delta_mean,
               round(total_revenue - median_revenue, 2) AS delta_median
        FROM regulars CROSS JOIN stats ORDER BY total_revenue DESC, ID LIMIT 5
    """)


def occupancy(sql):
    yield "bounds", sql("""
        SELECT min(booking_date) AS first_booking, max(booking_date) AS last_booking,
               min(checkin_date) AS first_arrival, max(checkout_date) AS last_departure
        FROM confirmed HAVING count(*) > 0
    """)

    daily = sql("""
        WITH calendar AS (
            SELECT explode(sequence(DATE '2022-01-01', DATE '2026-12-12')) AS day
        ), nights AS (
            SELECT explode(sequence(checkin_date, date_sub(checkout_date, 1))) AS day,
                   total_guests FROM confirmed WHERE total_nights > 0
        ), counts AS (
            SELECT day, coalesce(sum(total_guests), 0) AS guests
            FROM calendar LEFT JOIN nights USING (day) GROUP BY day
        )
        SELECT *, guests * 100.0 / 300 AS occupancy_pct FROM counts
    """).cache()

    daily.createOrReplaceTempView("daily")

    yield "daily", daily.orderBy("day")

    yield "summary", sql("""
        SELECT avg(guests) AS avg_guests, avg(occupancy_pct) AS avg_occupancy_pct,
               max(guests) AS max_guests, min(guests) AS min_guests,
               count_if(guests = 0) AS empty_days FROM daily
    """)

    yield "highest", sql("SELECT * FROM daily ORDER BY guests DESC, day LIMIT 5")

    yield "lowest", sql(
        "SELECT * FROM daily WHERE guests > 0 ORDER BY guests, day LIMIT 5"
    )

    daily.unpersist()


# Не вынесено в константы что бы избежать циркулярного импорта
REPORTS = (stay, cancellations, lead, revenue, repeat, occupancy)


def run(number, directory):

    folder = Path(directory)
    folder.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.master("local[2]")
        .appName(f"hotel_{number}")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )

    try:
        if number == 0:
            return prepare(spark, folder)

        frame = spark.read.parquet(str(folder / "prepared"))
        frame.createOrReplaceTempView("enriched")
        frame.filter("is_not_canceled = 1").createOrReplaceTempView("confirmed")
        files = []

        for name, result in REPORTS[number - 1](spark.sql):
            path = folder / f"q{number}_{name}.csv"

            with path.open("w", encoding="utf-8", newline="") as stream:
                writer = csv_writer(stream)
                writer.writerow(result.columns)
                writer.writerows(result.collect())
            files.append(str(path))

        return files
    finally:
        spark.stop()


def validate(outputs):
    errors = []

    for number in range(1, 7):
        paths = outputs.get(number)

        if not paths:
            errors.append(f"Запрос {number}: нет результатов")

        for path in paths or []:
            try:
                with open(path, encoding="utf-8", newline="") as stream:
                    rows = reader(stream)
                    next(rows, None)

                    if not any(any(row) for row in rows):
                        errors.append(f"Запрос {number}: нет данных в {path}")
            except OSError as exc:
                errors.append(f"Запрос {number}: {exc}")

    if errors:
        raise ValueError("\n".join(errors))
    
    logger.info("Все шесть запросов вернули данные")


if __name__ == "__main__":
    target = OUTPUT / "local"
    run(0, target)
    validate({i: run(i, target) for i in range(1, 7)})
