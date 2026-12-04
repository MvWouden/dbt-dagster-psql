from datetime import date, datetime, timedelta

from dagster import (
    Field,
    MaterializeResult,
    MetadataValue,
    RunRequest,
    asset,
    define_asset_job,
    job,
    op,
    schedule,
)

from dbt_dagster_psql.constants import TZ, ZONE_INFO
from dbt_dagster_psql.ingestion.energy_prices import ingest_day


@asset(
    description="Fetches and stores tomorrow's Dutch 15-minute wholesale electricity prices.",
    group_name="energy_prices",
)
def tomorrows_energy_prices() -> MaterializeResult:
    # Determine tomorrow using Dutch local time.
    today = datetime.now(ZONE_INFO).date()
    tomorrow = today + timedelta(days=1)

    # Fetch and store the prices.
    count = ingest_day(tomorrow)

    return MaterializeResult(
        metadata={
            "delivery_date": MetadataValue.text(tomorrow.isoformat()),
            "intervals_loaded": MetadataValue.int(count),
        }
    )


energy_prices_job = define_asset_job(
    name="energy_prices_job",
    selection=[tomorrows_energy_prices],
)


# Run every day at 23:00 Dutch local time.
@schedule(
    job=energy_prices_job,
    cron_schedule="0 23 * * *",
    execution_timezone=TZ,
)
def energy_prices_daily_schedule() -> RunRequest:
    return RunRequest()


@op(
    config_schema={
        "delivery_date": Field(
            str,
            description="Dutch delivery date in YYYY-MM-DD format",
        )
    }
)
def ingest_energy_prices_for_date(context) -> int:
    delivery_date = date.fromisoformat(context.op_config["delivery_date"])

    count = ingest_day(delivery_date)

    context.log.info(f"Loaded {count} intervals for {delivery_date}")

    return count


@job(description="Manually ingest Dutch electricity prices for a selected date.")
def ingest_energy_prices_for_date_job() -> None:
    ingest_energy_prices_for_date()
