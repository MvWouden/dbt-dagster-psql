import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from urllib.parse import urlencode
from urllib.request import urlopen

import psycopg

from dbt_dagster_psql.config import get_psql_config
from dbt_dagster_psql.constants import ENERGY_API_URL, ZONE_INFO


@dataclass(frozen=True)
class EnergyPrice:
    """Wholesale electricity price for one delivery interval."""

    delivery_start: datetime
    delivery_end: datetime
    price_eur_kwh: Decimal


def fetch_prices(delivery_date: date) -> list[EnergyPrice]:
    """Fetch 15-minute wholesale electricity prices for one Dutch day."""
    params = urlencode(
        {
            "energyType": "ENERGY_TYPE_ELECTRICITY",
            "date": delivery_date.strftime("%d-%m-%Y"),
            "interval": "INTERVAL_QUARTER",
        }
    )

    with urlopen(f"{ENERGY_API_URL}?{params}", timeout=30) as response:
        payload = json.loads(response.read().decode("utf-8"))

    start = datetime.combine(delivery_date, time.min, tzinfo=ZONE_INFO).astimezone(UTC)
    end = datetime.combine(
        delivery_date + timedelta(days=1), time.min, tzinfo=ZONE_INFO
    ).astimezone(UTC)

    prices: list[EnergyPrice] = []

    for item in payload["base"]:
        delivery_start = datetime.fromisoformat(item["start"])

        if start <= delivery_start < end:
            prices.append(
                EnergyPrice(
                    delivery_start=delivery_start,
                    delivery_end=datetime.fromisoformat(item["end"]),
                    price_eur_kwh=Decimal(item["price"]["value"]),
                )
            )

    return prices


def load_prices(prices: list[EnergyPrice]) -> None:
    """Insert prices, updating an interval if it already exists."""
    with (
        psycopg.connect(**get_psql_config()) as conn,
        conn.cursor() as cur,
    ):
        cur.execute("""
            CREATE SCHEMA IF NOT EXISTS raw;

            CREATE TABLE IF NOT EXISTS raw.energy_prices (
                delivery_start TIMESTAMPTZ PRIMARY KEY,
                delivery_end TIMESTAMPTZ NOT NULL,
                price_eur_kwh NUMERIC(12, 8) NOT NULL,
                source TEXT NOT NULL DEFAULT 'energyzero',
                fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """)

        cur.executemany(
            """
            INSERT INTO raw.energy_prices (
                delivery_start,
                delivery_end,
                price_eur_kwh
            )
            VALUES (%s, %s, %s)
            ON CONFLICT (delivery_start) DO UPDATE SET
                delivery_end = EXCLUDED.delivery_end,
                price_eur_kwh = EXCLUDED.price_eur_kwh,
                fetched_at = NOW();
            """,
            [
                (
                    price.delivery_start,
                    price.delivery_end,
                    price.price_eur_kwh,
                )
                for price in prices
            ],
        )


def ingest_day(delivery_date: date) -> int:
    """Fetch and persist all prices for a delivery date."""
    prices = fetch_prices(delivery_date)

    if not prices:
        raise ValueError(f"No prices returned for {delivery_date}")

    load_prices(prices)
    return len(prices)
