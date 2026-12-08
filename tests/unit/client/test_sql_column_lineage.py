"""Tests for SQL-standard column lineage extraction and DataHub registration."""

from unittest.mock import Mock

import pandas as pd

from datahub_client import datahub_client as client_module
from datahub_client.column_lineage import build_sql_column_lineage


SQL_QUERY = """
WITH paid_orders AS (
    SELECT
        c.region,
        o.customer_id,
        o.amount
    FROM customers AS c
    INNER JOIN orders AS o
        ON o.customer_id = c.customer_id
    WHERE o.status = 'paid'
), customer_revenue AS (
    SELECT
        region,
        customer_id,
        SUM(amount) AS total_amount
    FROM paid_orders
    GROUP BY region, customer_id
)
SELECT
    region,
    COUNT(customer_id) AS customer_count,
    SUM(total_amount) AS revenue
FROM customer_revenue
GROUP BY region
"""


EXPECTED_COLUMN_LINEAGE = {
    "region": ["customers.region"],
    "customer_count": ["orders.customer_id"],
    "revenue": ["orders.amount"],
}


def test_build_sql_column_lineage_with_standard_sql_ctes_joins_and_aggregations():
    """Resolve output columns through CTEs, a join, filters, and aggregations."""
    lineage = build_sql_column_lineage(SQL_QUERY)

    assert lineage == EXPECTED_COLUMN_LINEAGE


def test_pandas_job_registers_sql_column_lineage_in_datahub(monkeypatch):
    """Pass SQL-derived lineage from a Pandas job to the DataHub client."""
    # The DataFrame represents the result produced by the Python/Pandas job.
    result_df = pd.DataFrame(
        [
            {"region": "north", "customer_count": 12, "revenue": 1540.50},
            {"region": "south", "customer_count": 8, "revenue": 920.00},
        ]
    )

    lineage = build_sql_column_lineage(SQL_QUERY)

    emitted = {}

    def capture_pipeline_metadata(**kwargs):
        emitted.update(kwargs)

    monkeypatch.setattr(
        client_module,
        "emit_pipeline_metadata",
        capture_pipeline_metadata,
    )

    # Bypass emitter construction: this test verifies the client delegation
    # contract without requiring a running DataHub instance.
    client = client_module.DatahubClient.__new__(client_module.DatahubClient)
    client._config = Mock(name="datahub_config")
    client._emitter = Mock(name="datahub_emitter")

    output_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "analytics.regional_revenue,PROD)"
    )

    registered = client.register_pipeline_run(
        dag_id="regional_revenue_etl",
        task_id="aggregate_regional_revenue",
        flow_name="regional_revenue_job",
        airflow_run_id="manual__sql_lineage_test",
        execution_ts="2026-12-07T10:00:00Z",
        inputs=[
            "urn:li:dataset:(urn:li:dataPlatform:postgres,raw.customers,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:postgres,raw.orders,PROD)",
        ],
        outputs=[output_urn],
        column_lineage=lineage,
        status="SUCCESS",
        raise_on_error=True,
    )

    assert list(result_df.columns) == ["region", "customer_count", "revenue"]
    assert registered is True
    assert emitted["inputs"] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,raw.customers,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:postgres,raw.orders,PROD)",
    ]
    assert emitted["outputs_metadata"] == [
        {
            "path": output_urn,
            "version": None,
            "column_lineage": EXPECTED_COLUMN_LINEAGE,
        }
    ]
