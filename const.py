from pathlib import Path
from os import getenv

ROOT = Path(__file__).resolve().parent
DATA = Path(getenv("HOTEL_DATA", ROOT / "data"))
OUTPUT = Path(getenv("HOTEL_OUTPUT", ROOT / "output"))

SCHEMAS = {
    "bookings": """ID string, client_ID string, n_adults int, n_children int,
        weekend_nights int, week_nights int, meal_plan_id string, car_parking_space int,
        room_type_id string, lead_time int, year int, month int, date int,
        market_segment string, repeated_guest int, previous_cancellations int,
        previous_bookings_not_canceled int, avg_room_price decimal(12,2),
        special_requests int, status string""",
    "clients": """client_ID string, client_name string, country_code string,
        loyalty_tier string, registration_year int""",
    "meal_plans": """meal_plan_id string, meal_plan string,
        price_per_adult int, price_per_child int""",
    "room_types": """room_type_id string, room_type string, max_adults int,
        max_children int, base_price int""",
}
