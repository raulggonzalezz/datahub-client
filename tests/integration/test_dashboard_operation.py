"""Register real IDEA app operations in a DataHub instance."""

import json
import logging
import os
import sys
import time
import uuid
from typing import Any

from datahub_client.config import DataHubConfig
from datahub_client.datahub_client import DatahubClient


LOGGER = logging.getLogger("datahub_dashboard_operations_integration")

DATAHUB_URL = os.getenv("DATAHUB_URL", "http://localhost:8081")
DATAHUB_TOKEN = os.getenv("DATAHUB_TOKEN") or None

DATASET_PLATFORM = os.getenv("DATAHUB_DATASET_PLATFORM", "postgres")
ENVIRONMENT = os.getenv("DATAHUB_ENVIRONMENT", "PROD")
DATAFLOW_CLUSTER = os.getenv("DATAHUB_DATAFLOW_CLUSTER", "local")
DATAFLOW_ORCHESTRATOR = os.getenv("DATAHUB_DATAFLOW_ORCHESTRATOR", "isdf")
DATAFLOW_ID = os.getenv(
    "DATAHUB_DATAFLOW_ID",
    "idea_app_operations",
)
DASHBOARD_PLATFORM = os.getenv("DATAHUB_DASHBOARD_PLATFORM", "isdf")

FLOW_NAME = "idea_app_operations"
DASHBOARD_ID = "IDEA app"

# This dataset is produced by the Fleet Analytics Polars integration example.
FLEET_DATA_PRODUCT = "analytics/fleet/daily_vehicle_metrics"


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


def register_operation(
    datahub_client: DatahubClient,
    *,
    object_name: str,
    task_id: str,
    inputs: list[str] | None = None,
) -> dict[str, Any]:
    """Register one successful operation executed by the IDEA app."""
    execution_ts = int(time.time() * 1000)
    run_slug = task_id.lower().replace(" ", "_")
    run_id = f"{run_slug}_obj_{object_name}"

    registered = datahub_client.register_dashboard_operation(
        flow_name=FLOW_NAME,
        dashboard_id=DASHBOARD_ID,
        task_id=task_id,
        run_id=run_id,
        execution_ts=execution_ts,
        status="SUCCESS",
        inputs=inputs,
        outputs_metadata=None,
        raise_on_error=True,
    )

    return {
        "task_id": task_id,
        "run_id": run_id,
        "execution_ts": execution_ts,
        "inputs": inputs or [],
        "registered": registered,
    }


def run_dashboard_operations(datahub_client: DatahubClient) -> list[dict[str, Any]]:
    """Register the login and data-export operations in sequence."""
    results = []

    # Login is an application operation and does not consume the data product.
    results.append(
        register_operation(
            datahub_client,
            object_name="c02843",
            task_id="Login OK",
            inputs=[FLEET_DATA_PRODUCT],
        )
    )

    # Export consumes the Fleet Analytics data product as an application input.
    results.append(
        register_operation(
            datahub_client,
            object_name=FLEET_DATA_PRODUCT,
            task_id="Export data",
            inputs=[FLEET_DATA_PRODUCT],
        )
    )

    return results


def main() -> int:
    """Run the dashboard-operation integration scenario against DataHub."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    LOGGER.info("Connecting to DataHub GMS at %s", DATAHUB_URL)
    LOGGER.info(
        "Registering operations for dashboard %s on platform %s",
        DASHBOARD_ID,
        DASHBOARD_PLATFORM,
    )

    try:
        datahub_client = create_datahub_client()
        results = run_dashboard_operations(datahub_client)
    except Exception:
        LOGGER.exception("Dashboard operation registration failed")
        return 1

    LOGGER.info("Dashboard operation registration completed")
    print(json.dumps(results, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
