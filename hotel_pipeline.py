from logging import getLogger
from pathlib import Path
from csv import writer as csv_writer, reader
from os import environ
from sys import executable

from pyspark.sql import SparkSession

from const import DATA, OUTPUT, SCHEMAS
from queries import REPORTS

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


def run(number, directory):
    folder = Path(directory)
    folder.mkdir(parents=True, exist_ok=True)

    environ.setdefault("PYSPARK_PYTHON", executable)
    environ.setdefault("PYSPARK_DRIVER_PYTHON", executable)
    if not environ.get("JAVA_HOME"):
        for candidate in (
            Path("/usr/lib/jvm/java-17-openjdk-amd64"),
            Path(r"C:\Program Files\Eclipse Adoptium\jre-21.0.6.7-hotspot"),
        ):
            if candidate.exists():
                environ["JAVA_HOME"] = str(candidate)
                break

    spark = (
        SparkSession.builder.master("local[2]")
        .appName(f"hotel_{number}")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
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
