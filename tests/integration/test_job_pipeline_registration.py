"""Run a Python SQL job and register its metadata in a real DataHub instance."""

import json
import logging
import os
import sqlite3
import sys
import time

from datahub_client.column_lineage import build_sql_column_lineage
from datahub_client.config import DataHubConfig
from datahub_client.datahub_client import DatahubClient


LOGGER = logging.getLogger("datahub_job_integration")

DATAHUB_URL = os.getenv("DATAHUB_URL", "http://localhost:8081")
DATAHUB_TOKEN = os.getenv("DATAHUB_TOKEN") or None

DATASET_PLATFORM = os.getenv("DATAHUB_DATASET_PLATFORM", "postgres")
ENVIRONMENT = os.getenv("DATAHUB_ENVIRONMENT", "PROD")
DATAFLOW_CLUSTER = os.getenv("DATAHUB_DATAFLOW_CLUSTER", "local")
DATAFLOW_ORCHESTRATOR = os.getenv("DATAHUB_DATAFLOW_ORCHESTRATOR", "airflow")
DATAFLOW_ID = os.getenv("DATAHUB_DATAFLOW_ID", "regional_revenue_job")
DASHBOARD_PLATFORM = os.getenv("DATAHUB_DASHBOARD_PLATFORM", "idea")

INPUT_CUSTOMERS_PATH = "raw/customers"
INPUT_ORDERS_PATH = "raw/orders"
OUTPUT_PATH = "analytics/regional_revenue"

REGIONAL_REVENUE_SQL = """
WITH customer_orders AS (
    SELECT
        customers.region AS region,
        orders.customer_id AS customer_id,
        orders.amount AS amount
    FROM customers
    JOIN orders USING (customer_id)
)
SELECT
    region,
    COUNT(DISTINCT customer_id) AS customer_count,
    SUM(amount) AS revenue
FROM customer_orders
GROUP BY region
ORDER BY region
"""

SQL_SCHEMA = {
    "customers": {
        "customer_id": "INT",
        "region": "TEXT",
    },
    "orders": {
        "customer_id": "INT",
        "amount": "REAL",
    },
}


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


def execute_regional_revenue_sql() -> list[dict]:
    """Execute the sample transformation against an in-memory SQLite database."""
    connection = sqlite3.connect(":memory:")
    try:
        connection.executescript(
            """
            CREATE TABLE customers (
                customer_id INTEGER,
                region TEXT
            );

            CREATE TABLE orders (
                customer_id INTEGER,
                amount REAL
            );

            INSERT INTO customers VALUES
                (1, 'north'),
                (2, 'north'),
                (3, 'south');

            INSERT INTO orders VALUES
                (1, 100.0),
                (1, 50.0),
                (2, 200.0),
                (3, 80.0);
            """
        )

        cursor = connection.execute(REGIONAL_REVENUE_SQL)
        columns = [description[0] for description in cursor.description]
        return [
            dict(zip(columns, row))
            for row in cursor.fetchall()
        ]
    finally:
        connection.close()


def run_regional_revenue_job(datahub_client: DatahubClient) -> dict:
    """Execute the SQL job and emit its pipeline run and column lineage."""
    start_time_ms = int(time.time() * 1000)
    job_result = execute_regional_revenue_sql()
    execution_time_ms = int(time.time() * 1000)

    column_lineage = build_sql_column_lineage(
        sql=REGIONAL_REVENUE_SQL,
        schema=SQL_SCHEMA,
        dialect="sqlite",
    )

    registered = datahub_client.register_pipeline_run(
        dag_id="python_etl",
        task_id="regional_revenue",
        flow_name="regional_revenue_job",
        airflow_run_id=f"manual__python_job_integration_{start_time_ms}",
        execution_ts=execution_time_ms,
        start_time=start_time_ms,
        inputs=[
            INPUT_CUSTOMERS_PATH,
            INPUT_ORDERS_PATH,
        ],
        outputs_metadata=[
            {
                "path": OUTPUT_PATH,
                "version": None,
                "column_lineage": column_lineage,
            }
        ],
        status="SUCCESS",
        raise_on_error=True,
    )

    return {
        "registered": registered,
        "job_result": job_result,
        "column_lineage": column_lineage,
        "start_time_ms": start_time_ms,
        "execution_time_ms": execution_time_ms,
    }


def main() -> int:
    """Run the integration scenario against the configured DataHub instance."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    LOGGER.info("Connecting to DataHub GMS at %s", DATAHUB_URL)

    try:
        datahub_client = create_datahub_client()
        result = run_regional_revenue_job(datahub_client)
    except Exception:
        LOGGER.exception("The SQL job or DataHub metadata registration failed")
        return 1

    LOGGER.info("Pipeline metadata registration completed")
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
