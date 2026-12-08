"""Register real quality assertions and a quality incident in DataHub."""

import json
import logging
import os
import sys
import time
from typing import Any

from datahub_client.config import DataHubConfig
from datahub_client.datahub_client import DatahubClient


LOGGER = logging.getLogger("datahub_quality_operations_integration")

DATAHUB_URL = os.getenv("DATAHUB_URL", "http://localhost:8081")
DATAHUB_TOKEN = os.getenv("DATAHUB_TOKEN") or None

DATASET_PLATFORM = os.getenv("DATAHUB_DATASET_PLATFORM", "s3")
ENVIRONMENT = os.getenv("DATAHUB_ENVIRONMENT", "PROD")
DATAFLOW_CLUSTER = os.getenv("DATAHUB_DATAFLOW_CLUSTER", "local")
DATAFLOW_ORCHESTRATOR = os.getenv("DATAHUB_DATAFLOW_ORCHESTRATOR", "airflow")
DATAFLOW_ID = os.getenv("DATAHUB_DATAFLOW_ID", "isdf_quality_checks")
DASHBOARD_PLATFORM = os.getenv("DATAHUB_DASHBOARD_PLATFORM", "isdf")

# This dataset is used by the Fleet Analytics integration examples.
DATASET = os.getenv(
    "DATAHUB_QUALITY_DATASET",
    "analytics/fleet/daily_vehicle_metrics",
)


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


def register_quality_assertions(
    datahub_client: DatahubClient,
) -> list[dict[str, Any]]:
    """Register successful and failing quality checks for the dataset."""
    total_rows = 125000
    assertions = [
        {
            "rule_name": "completeness_vehicle_id",
            "status": "SUCCESS",
            "description": "All records contain a valid vehicle identifier.",
            "affected_rows": 0,
            "logic": "vehicle_id IS NOT NULL",
        },
        {
            "rule_name": "completeness_daily_metrics",
            "status": "FAILURE",
            "description": "Some records contain missing daily metrics.",
            "affected_rows": 125,
            "logic": (
                "distance_km IS NOT NULL "
                "AND fuel_consumption IS NOT NULL"
            ),
        },
        {
            "rule_name": "valid_speed_range",
            "status": "FAILURE",
            "description": "Some vehicle records contain invalid speed values.",
            "affected_rows": 18,
            "logic": "average_speed BETWEEN 0 AND 180",
        },
    ]

    results = []
    for assertion in assertions:
        timestamp_ms = int(time.time() * 1000)
        assertion_urn = datahub_client.register_quality_assertion(
            dataset=DATASET,
            rule_name=assertion["rule_name"],
            status=assertion["status"],
            description=assertion["description"],
            affected_rows=assertion["affected_rows"],
            total_rows=total_rows,
            logic=assertion["logic"],
            timestamp_ms=timestamp_ms,
            raise_on_error=True,
        )
        results.append(
            {
                **assertion,
                "total_rows": total_rows,
                "timestamp_ms": timestamp_ms,
                "assertion_urn": assertion_urn,
            }
        )

    return results


def register_quality_incident(
    datahub_client: DatahubClient,
) -> dict[str, Any]:
    """Register one incident summarizing the failed quality checks."""
    started_at = int(time.time() * 1000)
    incident_urn = datahub_client.register_dataset_incident(
        dataset=DATASET,
        title="Daily vehicle metrics quality degradation",
        description=(
            "Data quality degradation detected in daily vehicle metrics. "
            "125 records contain incomplete metrics and 18 records "
            "contain invalid speed values."
        ),
        incident_type="CUSTOM",
        custom_type="DATA_QUALITY",
        priority="HIGH",
        source_type="MANUAL",
        started_at=started_at,
        raise_on_error=True,
    )
    return {
        "incident_urn": incident_urn,
        "title": "Daily vehicle metrics quality degradation",
        "priority": "HIGH",
        "incident_type": "CUSTOM",
        "custom_type": "DATA_QUALITY",
        "source_type": "MANUAL",
        "started_at": started_at,
    }


def run_quality_scenario(
    datahub_client: DatahubClient,
) -> dict[str, Any]:
    """Register the quality assertions followed by their related incident."""
    assertions = register_quality_assertions(datahub_client)
    incident = register_quality_incident(datahub_client)
    return {
        "dataset": DATASET,
        "dataset_platform": DATASET_PLATFORM,
        "assertions": assertions,
        "incident": incident,
    }


def main() -> int:
    """Run the quality integration scenario against a DataHub instance."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    LOGGER.info("Connecting to DataHub GMS at %s", DATAHUB_URL)
    LOGGER.info(
        "Registering quality metadata for dataset %s on platform %s",
        DATASET,
        DATASET_PLATFORM,
    )

    try:
        datahub_client = create_datahub_client()
        results = run_quality_scenario(datahub_client)
    except Exception:
        LOGGER.exception("Quality metadata registration failed")
        return 1

    LOGGER.info("Quality metadata registration completed")
    print(json.dumps(results, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
