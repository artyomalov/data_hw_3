def stay(sql):
    """
    Аналитические запросы
    """

    sql("""SELECT year, month, year_month, avg(total_nights) AS avg_nights
           FROM confirmed GROUP BY year, month, year_month""").createOrReplaceTempView(
        "monthly"
    )
    sql("""SELECT month, avg(total_nights) AS avg_nights
           FROM confirmed GROUP BY month""").createOrReplaceTempView("months")

    yield "monthly", sql("""
        SELECT *, avg(avg_nights) OVER (
            PARTITION BY year ORDER BY month RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS moving_avg_3m FROM monthly ORDER BY year, month
    """)

    yield "extremes", sql("""
        SELECT 'max_year_month' AS extreme, year_month AS period, avg_nights
        FROM monthly WHERE avg_nights = (SELECT max(avg_nights) FROM monthly)
        UNION ALL
        SELECT 'min_year_month', year_month, avg_nights
        FROM monthly WHERE avg_nights = (SELECT min(avg_nights) FROM monthly)
        UNION ALL
        SELECT 'max_month', cast(month AS string), avg_nights
        FROM months WHERE avg_nights = (SELECT max(avg_nights) FROM months)
        UNION ALL
        SELECT 'min_month', cast(month AS string), avg_nights
        FROM months WHERE avg_nights = (SELECT min(avg_nights) FROM months)
        ORDER BY extreme, period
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
               100.0 * total_revenue / hotel_revenue AS hotel_share_pct
        FROM regulars CROSS JOIN stats ORDER BY total_revenue DESC, ID LIMIT 5
    """)

    yield "compare", sql("""
        WITH top5 AS (
            SELECT total_revenue FROM regulars ORDER BY total_revenue DESC, ID LIMIT 5
        )
        SELECT avg(top5.total_revenue) AS top5_avg_revenue,
               sum(top5.total_revenue) AS top5_total_revenue,
               stats.mean_revenue, stats.median_revenue,
               avg(top5.total_revenue) - stats.mean_revenue AS top5_avg_minus_mean,
               avg(top5.total_revenue) - stats.median_revenue AS top5_avg_minus_median
        FROM top5 CROSS JOIN stats
        GROUP BY stats.mean_revenue, stats.median_revenue
    """)


def occupancy(sql):
    yield "bounds", sql("""
        SELECT min(booking_date) AS min_date, max(booking_date) AS max_date,
               min(checkin_date) AS min_checkin, max(checkout_date) AS max_checkout
        FROM enriched HAVING count(*) > 0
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


REPORTS = (stay, cancellations, lead, revenue, repeat, occupancy)
