"""Run a Polars Parquet job and register its metadata in DataHub."""

import json
import logging
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

from datahub_client.column_lineage import build_polars_column_lineage
from datahub_client.config import DataHubConfig
from datahub_client.datahub_client import DatahubClient


LOGGER = logging.getLogger("polars_fleet_integration")

DATAHUB_URL = os.getenv("DATAHUB_URL", "http://localhost:8081")
DATAHUB_TOKEN = os.getenv("DATAHUB_TOKEN") or None

DATASET_PLATFORM = os.getenv("DATAHUB_DATASET_PLATFORM", "s3")
ENVIRONMENT = os.getenv("DATAHUB_ENVIRONMENT", "PROD")
DATAFLOW_CLUSTER = os.getenv("DATAHUB_DATAFLOW_CLUSTER", "local")
DATAFLOW_ORCHESTRATOR = os.getenv("DATAHUB_DATAFLOW_ORCHESTRATOR", "airflow")
DATAFLOW_ID = os.getenv(
    "DATAHUB_DATAFLOW_ID",
    "polars_fleet_analytics",
)
DASHBOARD_PLATFORM = os.getenv("DATAHUB_DASHBOARD_PLATFORM", "idea")

FLOW_NAME = "polars_fleet_analytics"
JOB_NAME = "fleet_daily_metrics_job"

INPUT_POSITIONS_DATASET = "raw/fleet/vehicle_position_readings"
INPUT_EVENTS_DATASET = "raw/fleet/vehicle_events"
OUTPUT_DATASET = "analytics/fleet/daily_vehicle_metrics"

DATA_DIRECTORY = Path(__file__).resolve().parent / "data" / "polars_fleet"
POSITIONS_FILE = DATA_DIRECTORY / "vehicle_position_readings.parquet"
EVENTS_FILE = DATA_DIRECTORY / "vehicle_events.parquet"
OUTPUT_FILE = DATA_DIRECTORY / "daily_vehicle_metrics.parquet"


def create_datahub_client() -> DatahubClient:
    """Create a DataHub client using the configured GMS endpoint."""
    config = DataHubConfig(
        url=DATAHUB_URL,
        token=DATAHUB_TOKEN,
        dataset_platform=DATASET_PLATFORM,
        environment=ENVIRONMENT,
        dataflow_cluster=DATAFLOW_CLUSTER,
        dataflow_orchestrator=DATAFLOW_ORCHESTRATOR,
        dataflow_id=DATAFLOW_ID,
        dashboard_platform=DASHBOARD_PLATFORM,
    )
    return DatahubClient(config=config)


def create_sample_parquet_files() -> None:
    """Create deterministic Parquet inputs for the integration scenario."""
    DATA_DIRECTORY.mkdir(parents=True, exist_ok=True)

    positions = pl.DataFrame(
        {
            "vehicle_id": ["VH-101", "VH-101", "VH-101", "VH-205", "VH-205"],
            "recorded_at": [
                datetime(2026, 12, 1, 8, 0),
                datetime(2026, 12, 1, 12, 0),
                datetime(2026, 12, 2, 9, 0),
                datetime(2026, 12, 1, 7, 30),
                datetime(2026, 12, 2, 10, 15),
            ],
            "distance_km": [42.5, 37.2, 51.8, 63.4, 48.1],
            "speed_kmh": [62.0, 71.5, 58.0, 68.2, 55.7],
        }
    )

    events = pl.DataFrame(
        {
            "event_vehicle_id": ["VH-101", "VH-101", "VH-205", "VH-205"],
            "occurred_at": [
                datetime(2026, 12, 1, 10, 30),
                datetime(2026, 12, 2, 11, 0),
                datetime(2026, 12, 1, 14, 0),
                datetime(2026, 12, 2, 15, 30),
            ],
            "event_type": ["maintenance", "warning", "warning", "maintenance"],
            "severity": [2, 1, 2, 3],
        }
    )

    positions.write_parquet(POSITIONS_FILE)
    events.write_parquet(EVENTS_FILE)


def build_daily_metrics() -> tuple[pl.LazyFrame, pl.DataFrame, dict[str, list[str]]]:
    """Read the Parquet inputs, build daily metrics and extract column lineage."""
    positions_lf = pl.scan_parquet(POSITIONS_FILE)
    events_lf = pl.scan_parquet(EVENTS_FILE)

    daily_positions_lf = (
        positions_lf
        .with_columns(
            pl.col("recorded_at").dt.date().alias("service_date")
        )
        .group_by(["vehicle_id", "service_date"])
        .agg(
            pl.col("distance_km").sum().round(2).alias("total_distance_km"),
            pl.col("speed_kmh").mean().round(2).alias("average_speed_kmh"),
            pl.col("speed_kmh").max().round(2).alias("max_speed_kmh"),
        )
    )

    daily_events_lf = (
        events_lf
        .with_columns(
            pl.col("occurred_at").dt.date().alias("event_date")
        )
        .group_by(["event_vehicle_id", "event_date"])
        .agg(
            pl.len().alias("event_count"),
            (pl.col("event_type") == "maintenance")
            .sum()
            .alias("maintenance_event_count"),
            pl.col("severity").max().alias("max_event_severity"),
        )
        .rename(
            {
                "event_vehicle_id": "vehicle_id",
                "event_date": "service_date",
            }
        )
    )

    result_lf = (
        daily_positions_lf
        .join(
            daily_events_lf,
            on=["vehicle_id", "service_date"],
            how="left",
        )
        .with_columns(
            pl.col("event_count").fill_null(0),
            pl.col("maintenance_event_count").fill_null(0),
            pl.col("max_event_severity").fill_null(0),
        )
        .select(
            "vehicle_id",
            "service_date",
            "total_distance_km",
            "average_speed_kmh",
            "max_speed_kmh",
            "event_count",
            "maintenance_event_count",
            "max_event_severity",
        )
        .sort(["service_date", "vehicle_id"])
    )

    # Extract lineage from the LazyFrame plan before collecting the result.
    column_lineage = build_polars_column_lineage(result_lf)
    job_result = result_lf.collect()
    job_result.write_parquet(OUTPUT_FILE)

    return result_lf, job_result, column_lineage


def run_polars_fleet_job(datahub_client: DatahubClient) -> dict[str, Any]:
    """Execute the Polars job and register its run and column lineage."""
    start_time_ms = int(time.time() * 1000)

    _, job_result, column_lineage = build_daily_metrics()

    execution_time_ms = int(time.time() * 1000)
    run_id = f"manual__polars_fleet_integration_{start_time_ms}"

    registered = datahub_client.register_pipeline_run(
        dag_id=FLOW_NAME,
        task_id=JOB_NAME,
        flow_name=FLOW_NAME,
        airflow_run_id=run_id,
        execution_ts=execution_time_ms,
        start_time=start_time_ms,
        inputs=[
            INPUT_POSITIONS_DATASET,
            INPUT_EVENTS_DATASET,
        ],
        outputs_metadata=[
            {
                "path": OUTPUT_DATASET,
                "version": "222343",
                "column_lineage": column_lineage,
            }
        ],
        status="SUCCESS",
        raise_on_error=True,
    )

    return {
        "registered": registered,
        "flow_name": FLOW_NAME,
        "job_name": JOB_NAME,
        "input_files": [str(POSITIONS_FILE), str(EVENTS_FILE)],
        "output_file": str(OUTPUT_FILE),
        "input_datasets": [INPUT_POSITIONS_DATASET, INPUT_EVENTS_DATASET],
        "output_dataset": OUTPUT_DATASET,
        "row_count": job_result.height,
        "job_result": job_result.to_dicts(),
        "column_lineage": column_lineage,
        "start_time_ms": start_time_ms,
        "execution_time_ms": execution_time_ms,
    }


def main() -> int:
    """Run the Polars integration scenario against the configured DataHub."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    LOGGER.info("Connecting to DataHub GMS at %s", DATAHUB_URL)
    LOGGER.info("Preparing Parquet inputs in %s", DATA_DIRECTORY)

    try:
        create_sample_parquet_files()
        datahub_client = create_datahub_client()
        result = run_polars_fleet_job(datahub_client)
    except Exception:
        LOGGER.exception("The Polars job or DataHub metadata registration failed")
        return 1

    LOGGER.info("Polars pipeline metadata registration completed")
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
