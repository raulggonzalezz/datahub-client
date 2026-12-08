"""Unit tests for DataHub URN builders."""

import pytest

from datahub_client.config import DataHubConfig
from datahub_client import urn_builder


@pytest.fixture
def datahub_config() -> DataHubConfig:
    return DataHubConfig(
        url="http://datahub.example",
        token="test-token",
        dataset_platform="s3",
        environment="PROD",
        dataflow_cluster="tracecore-cluster",
        dataflow_orchestrator="airflow",
        dataflow_id="default-flow",
        dashboard_platform="superset",
    )


def test_get_dataset_platform_urn(datahub_config: DataHubConfig) -> None:
    assert urn_builder.get_dataset_platform_urn(config=datahub_config) == (
        "urn:li:dataPlatform:s3"
    )


def test_make_dataset_urn(datahub_config: DataHubConfig) -> None:
    assert urn_builder.make_dataset_urn(
        "s3://bucket/my dataset/",
        config=datahub_config,
    ) == "urn:li:dataset:(urn:li:dataPlatform:s3,bucket.my-dataset,PROD)"


def test_make_dataset_urn_uses_passed_configuration() -> None:
    config = DataHubConfig(
        url="http://other-datahub.example",
        token=None,
        dataset_platform="postgres",
        environment="DEV",
        dataflow_cluster="tracecore-cluster",
        dataflow_orchestrator="prefect",
        dataflow_id="other-flow",
        dashboard_platform="metabase",
    )

    assert urn_builder.make_dataset_urn("public.table", config=config) == (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,public.table,DEV)"
    )


def test_make_schema_field_urn() -> None:
    dataset_urn = "urn:li:dataset:(urn:li:dataPlatform:s3,bucket.table,PROD)"

    assert urn_builder.make_schema_field_urn(dataset_urn, "customer id") == (
        f"urn:li:schemaField:({dataset_urn},customer-id)"
    )


def test_make_dataflow_urn_uses_default_flow(
    datahub_config: DataHubConfig,
) -> None:
    assert urn_builder.make_dataflow_urn(config=datahub_config) == (
        "urn:li:dataFlow:(airflow,default-flow,tracecore-cluster)"
    )


def test_make_dataflow_urn_uses_explicit_flow(
    datahub_config: DataHubConfig,
) -> None:
    assert urn_builder.make_dataflow_urn(
        "daily sales/ingestion",
        config=datahub_config,
    ) == "urn:li:dataFlow:(airflow,daily-sales.ingestion,tracecore-cluster)"


def test_make_datajob_urn(datahub_config: DataHubConfig) -> None:
    assert urn_builder.make_datajob_urn(
        "aggregate sales",
        config=datahub_config,
    ) == (
        "urn:li:dataJob:("
        "urn:li:dataFlow:(airflow,default-flow,tracecore-cluster),"
        "aggregate-sales)"
    )


def test_make_datajob_urn_with_explicit_flow(
    datahub_config: DataHubConfig,
) -> None:
    assert urn_builder.make_datajob_urn(
        "aggregate sales",
        "monthly sales",
        config=datahub_config,
    ) == (
        "urn:li:dataJob:("
        "urn:li:dataFlow:(airflow,monthly-sales,tracecore-cluster),"
        "aggregate-sales)"
    )


def test_make_dashboard_urn(datahub_config: DataHubConfig) -> None:
    assert urn_builder.make_dashboard_urn(
        "sales overview",
        config=datahub_config,
    ) == "urn:li:dashboard:(superset,sales-overview)"


def test_make_container_urn() -> None:
    assert urn_builder.make_container_urn("business area/sales") == (
        "urn:li:container:business-area.sales"
    )


def test_make_tag_urn() -> None:
    assert urn_builder.make_tag_urn("sensitive data") == (
        "urn:li:tag:sensitive-data"
    )


def test_make_glossary_term_urn() -> None:
    assert urn_builder.make_glossary_term_urn("customer identifier") == (
        "urn:li:glossaryTerm:customer-identifier"
    )


def test_make_domain_urn() -> None:
    assert urn_builder.make_domain_urn("commercial/operations") == (
        "urn:li:domain:commercial.operations"
    )


def test_make_user_urn() -> None:
    assert urn_builder.make_user_urn("john doe") == "urn:li:corpuser:john-doe"


def test_make_chart_urn(datahub_config: DataHubConfig) -> None:
    assert urn_builder.make_chart_urn(
        "sales by region",
        config=datahub_config,
    ) == "urn:li:chart:(superset,sales-by-region)"


def test_make_assertion_urn_is_deterministic() -> None:
    first = urn_builder.make_assertion_urn("sales/orders", "not null:order.id")
    second = urn_builder.make_assertion_urn("sales/orders", "not null:order.id")

    assert first == second
    assert first == "urn:li:assertion:sales_orders__not-null_order_id"


def test_make_assertion_urn_distinguishes_rules() -> None:
    first = urn_builder.make_assertion_urn("sales", "not null")
    second = urn_builder.make_assertion_urn("sales", "unique")

    assert first != second


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("s3://bucket/path/", "bucket.path"),
        ("s3a://bucket/path", "bucket.path"),
        ("  dataset name  ", "dataset-name"),
        ("", ""),
    ],
)
def test_clean(value: str, expected: str) -> None:
    assert urn_builder._clean(value) == expected
