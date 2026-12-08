"""Run a PySpark Parquet job and register its execution in DataHub."""

import json
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession, functions as F

from datahub_client.column_lineage import build_spark_column_lineage
from datahub_client.config import DataHubConfig
from datahub_client.datahub_client import DatahubClient


LOGGER = logging.getLogger("spark_pipeline_integration")

DATAHUB_URL = os.getenv("DATAHUB_URL", "http://localhost:8081")
DATAHUB_TOKEN = os.getenv("DATAHUB_TOKEN") or None

# The sample data is stored as local Parquet files. Use the "file" platform
# unless the same logical datasets are already registered on another platform.
DATASET_PLATFORM = os.getenv("DATAHUB_DATASET_PLATFORM", "s3")
ENVIRONMENT = os.getenv("DATAHUB_ENVIRONMENT", "PROD")
DATAFLOW_CLUSTER = os.getenv("DATAHUB_DATAFLOW_CLUSTER", "local")
DATAFLOW_ORCHESTRATOR = os.getenv("DATAHUB_DATAFLOW_ORCHESTRATOR", "airflow")
DATAFLOW_ID = os.getenv("DATAHUB_DATAFLOW_ID", "spark_fleet_analytics")
DASHBOARD_PLATFORM = os.getenv("DATAHUB_DASHBOARD_PLATFORM", "isdf")

FLOW_NAME = "spark_fleet_analytics"
JOB_NAME = "fleet_daily_metrics_spark_job"

INPUT_DATASET = "raw/fleet/vehicle_position_readings_spark"
OUTPUT_DATASET = "analytics/fleet/daily_vehicle_metrics_spark"

DATA_DIRECTORY = Path(__file__).resolve().parent / "data" / "spark_fleet"
INPUT_FILE = DATA_DIRECTORY / "vehicle_position_readings.parquet"
OUTPUT_DIRECTORY = DATA_DIRECTORY / "daily_vehicle_metrics"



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


def create_spark_session() -> SparkSession:
    """Create a local Spark session for the integration scenario."""
    return (
        SparkSession.builder
        .appName("datahub-spark-pipeline-integration")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .getOrCreate()
    )


def create_sample_parquet_input(spark: SparkSession) -> None:
    """Create deterministic Parquet input data for the Spark job."""
    DATA_DIRECTORY.mkdir(parents=True, exist_ok=True)

    rows = [
        ("VH-101", "2026-12-01 08:00:00", 42.5, 62.0),
        ("VH-101", "2026-12-01 12:00:00", 37.2, 71.5),
        ("VH-101", "2026-12-02 09:00:00", 51.8, 58.0),
        ("VH-205", "2026-12-01 07:30:00", 63.4, 68.2),
        ("VH-205", "2026-12-02 10:15:00", 48.1, 55.7),
    ]
    schema = "vehicle_id STRING, recorded_at STRING, distance_km DOUBLE, speed_kmh DOUBLE"

    (
        spark.createDataFrame(rows, schema=schema)
        .withColumn("recorded_at", F.to_timestamp("recorded_at"))
        .write
        .mode("overwrite")
        .parquet(str(INPUT_FILE))
    )


def build_daily_metrics(spark: SparkSession) -> tuple[Any, list[dict[str, Any]], dict[str, list[str]]]:
    """Read the Parquet input, aggregate daily metrics and extract lineage."""
    positions_df = spark.read.parquet(str(INPUT_FILE))

    result_df = (
        positions_df
        .withColumn("service_date", F.to_date("recorded_at"))
        .groupBy("vehicle_id", "service_date")
        .agg(
            F.sum("distance_km").alias("total_distance_km"),
            F.round(F.avg("speed_kmh"), 2).alias("average_speed_kmh"),
            F.round(F.max("speed_kmh"), 2).alias("max_speed_kmh"),
            F.count(F.lit(1)).alias("reading_count"),
        )
        .select(
            "vehicle_id",
            "service_date",
            "total_distance_km",
            "average_speed_kmh",
            "max_speed_kmh",
            "reading_count",
        )
        .orderBy("service_date", "vehicle_id")
    )

    # Extract lineage from the analyzed Catalyst plan before writing the output.
    column_lineage = build_spark_column_lineage(result_df)

    (
        result_df.write
        .mode("overwrite")
        .parquet(str(OUTPUT_DIRECTORY))
    )
    job_result = [row.asDict(recursive=True) for row in result_df.collect()]

    return result_df, job_result, column_lineage


def run_spark_fleet_job(datahub_client: DatahubClient, spark: SparkSession) -> dict[str, Any]:
    """Execute the Spark job and register its run and column lineage."""
    start_time_ms = int(time.time() * 1000)

    _, job_result, column_lineage = build_daily_metrics(spark)

    execution_time_ms = int(time.time() * 1000)
    run_id = f"manual__spark_fleet_integration_{start_time_ms}"

    registered = datahub_client.register_pipeline_run(
        dag_id=FLOW_NAME,
        task_id=JOB_NAME,
        flow_name=FLOW_NAME,
        airflow_run_id=run_id,
        execution_ts=execution_time_ms,
        start_time=start_time_ms,
        inputs=[INPUT_DATASET],
        outputs_metadata=[
            {
                "path": OUTPUT_DATASET,
                "version": None,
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
        "run_id": run_id,
        "input_file": str(INPUT_FILE),
        "output_directory": str(OUTPUT_DIRECTORY),
        "input_dataset": INPUT_DATASET,
        "output_dataset": OUTPUT_DATASET,
        "row_count": len(job_result),
        "job_result": job_result,
        "column_lineage": column_lineage,
        "start_time_ms": start_time_ms,
        "execution_time_ms": execution_time_ms,
    }


def main() -> int:
    """Run the Spark integration scenario against the configured DataHub."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    LOGGER.info("Connecting to DataHub GMS at %s", DATAHUB_URL)
    spark = None

    try:
        spark = create_spark_session()
        create_sample_parquet_input(spark)
        datahub_client = create_datahub_client()
        result = run_spark_fleet_job(datahub_client, spark)
    except Exception:
        LOGGER.exception("The Spark job or DataHub metadata registration failed")
        return 1
    finally:
        if spark is not None:
            spark.stop()

    LOGGER.info("Spark pipeline metadata registration completed")
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
