# DataHub Client

A Python client for publishing operational metadata, dataset lineage, pipeline executions, dashboard activity, data-quality assertions, and dataset incidents to DataHub.

The client is intended to be embedded in Python applications and services. It can be called from batch pipelines, SQL/Python/Spark/Polars jobs, web applications, APIs, and polling or ingestion services. The integration point is the moment at which the application knows what it read, produced, checked, or executed.

## Contents

- [Capabilities](#capabilities)
- [Installation](#installation)
- [Configuration](#configuration)
- [Creating the client](#creating-the-client)
- [API reference](#api-reference)
  - [`register_pipeline_run`](#register_pipeline_run)
  - [`register_dashboard_operation`](#register_dashboard_operation)
  - [`register_quality_assertion`](#register_quality_assertion)
  - [`register_dataset_incident`](#register_dataset_incident)
- [Column lineage](#column-lineage)
- [Integration patterns](#integration-patterns)
- [Dataset identifiers and timestamps](#dataset-identifiers-and-timestamps)
- [Error handling and logging](#error-handling-and-logging)
- [Implementation notes](#implementation-notes)

## Capabilities

The public `DatahubClient` API provides four registration operations:

| Operation | Purpose | Return value |
|---|---|---|
| `register_pipeline_run()` | Register a pipeline/job, its input and output datasets, lineage, and a process execution | `bool` |
| `register_dashboard_operation()` | Register an operational event associated with a dashboard, including its datasets and execution | `bool` |
| `register_quality_assertion()` | Register a dataset quality rule and one result for that rule | Assertion URN (`str`) or `None` |
| `register_dataset_incident()` | Register an incident associated with a dataset | Incident URN (`str`) or `None` |

The client uses a configured DataHub REST emitter to publish metadata and a DataHub graph client to read existing aspects where needed. Metadata preparation and emission are handled internally; application code should normally use `DatahubClient` rather than calling the internal metadata functions directly.

## Installation

Install the package in the target application's Python environment using the package's normal installation method. For a local checkout managed with `uv`:

```bash
uv sync
```

Optional integrations require their corresponding runtime libraries. For example, a Spark application needs a compatible `pyspark` installation and a compatible Java runtime. Spark can run locally with `local[*]`; a separate Spark cluster is not required just to create a local Spark session.

The exact dependency groups and optional extras are defined by the project's `pyproject.toml`.

## Configuration

`DataHubConfig` is an immutable configuration object. All fields are required by its current definition.

```python
from datahub_client.config import DataHubConfig

config = DataHubConfig(
    url="http://localhost:8081",
    token=None,
    dataset_platform="s3",
    environment="PROD",
    dataflow_cluster="production",
    dataflow_orchestrator="airflow",
    dataflow_id="customer_analytics",
    dashboard_platform="superset",
)
```

### Configuration fields

| Field | Description | Example |
|---|---|---|
| `url` | DataHub GMS base URL | `http://datahub-gms:8080` |
| `token` | Optional DataHub authentication token | `None` or a secret value |
| `dataset_platform` | DataHub platform identifier used to build dataset URNs | `s3`, `postgres`, `snowflake` |
| `environment` | Environment identifier included in dataset URNs and attached as TraceCore environment metadata | `DEV`, `QA`, `PROD` |
| `dataflow_cluster` | Cluster identifier used in DataFlow and process-instance metadata | `production` |
| `dataflow_orchestrator` | Orchestrator identifier used when building DataFlow URNs; also used by dashboard-operation process instances | `airflow`, `spark`, `isdf` |
| `dataflow_id` | Default DataFlow identifier when no flow name is supplied to the URN builder | `customer_analytics` |
| `dashboard_platform` | Platform identifier used to build dashboard URNs | `superset`, `tableau`, `looker` |

Use the actual DataHub platform identifiers configured in your DataHub deployment. Storage formats such as Parquet and Delta are formats, not platform identifiers. For object storage such as AWS S3 or MinIO, `s3` is the intended platform identifier in the integration examples used by this project.

### Environment variables

The library accepts a `DataHubConfig` object; it does not automatically read environment variables. Applications can build the object from their own settings layer. For example:

```python
import os

config = DataHubConfig(
    url=os.environ["DATAHUB_URL"],
    token=os.getenv("DATAHUB_TOKEN"),
    dataset_platform=os.getenv("DATAHUB_DATASET_PLATFORM", "s3"),
    environment=os.getenv("DATAHUB_ENVIRONMENT", "DEV"),
    dataflow_cluster=os.getenv("DATAHUB_DATAFLOW_CLUSTER", "local"),
    dataflow_orchestrator=os.getenv("DATAHUB_DATAFLOW_ORCHESTRATOR", "airflow"),
    dataflow_id=os.getenv("DATAHUB_DATAFLOW_ID", "default_flow"),
    dashboard_platform=os.getenv("DATAHUB_DASHBOARD_PLATFORM", "superset"),
)
```

Keep tokens in a secret manager or environment configuration. Do not commit credentials to source control.

## Creating the client

Create one client for an application process and reuse it for its metadata-registration calls. The constructor creates the REST emitter and graph client.

```python
from datahub_client.datahub_client import DatahubClient

client = DatahubClient(config)
```

The public class name is `DatahubClient` (lowercase `h` in `hub`).

## API reference

### `register_pipeline_run`

Register one pipeline/job execution and its dataset metadata.

```python
client.register_pipeline_run(
    dag_id="daily_customer_metrics",
    task_id="aggregate_customer_metrics",
    flow_name="customer_analytics",
    airflow_run_id="manual__2026-12-08T10:00:00",
    execution_ts="1796733900000",
    start_time=1796733600000,
    inputs=["raw/customers", "raw/orders"],
    outputs_metadata=[
        {
            "path": "analytics/customer_metrics",
            "version": "v1",
            "column_lineage": {
                "customer_id": ["customers.id", "orders.customer_id"],
                "order_count": ["orders.id"],
            },
        }
    ],
    status="SUCCESS",
    raise_on_error=True,
)
```

**Parameters**

| Parameter | Description |
|---|---|
| `dag_id` | Pipeline/DAG identifier accepted by the public API. The current metadata implementation derives the DataFlow from `flow_name` and the DataJob from `task_id`. |
| `task_id` | Job/task identifier. It is used as the DataJob name within the DataFlow. |
| `flow_name` | Logical pipeline name. Calls using the same flow name target the same DataFlow. |
| `airflow_run_id` | Run identifier used as part of the generated process-instance ID. The parameter name is retained in the API even when the caller is not Airflow. |
| `execution_ts` | Execution end timestamp in Unix milliseconds in the current pipeline-emission implementation. |
| `inputs` | Input dataset names or paths. These are names/paths, not DataHub URNs. |
| `outputs_metadata` | Preferred output representation. Each item requires `path` and may include `version` and `column_lineage`. |
| `status` | Execution status. `SUCCESS` is recorded as success; other values are treated as failure by the current implementation. |
| `start_time` | Execution start timestamp in Unix milliseconds. |
| `outputs` | Legacy output-path argument. Use `outputs_metadata` for new integrations. |
| `column_lineage` | Legacy/shared lineage mapping used when normalizing legacy outputs or as a default for output items without their own mapping. Prefer specifying lineage inside each `outputs_metadata` item. |
| `raise_on_error` | If `False` (default), log the exception and return `False`. If `True`, propagate the exception to the caller. |

**Output metadata format**

```python
outputs_metadata = [
    {
        "path": "analytics/customer_metrics",
        "version": "2026-12-08",
        "column_lineage": {
            "customer_id": ["customers.id", "orders.customer_id"],
            "total_spend": ["orders.amount"],
        },
    }
]
```

- `path` is mandatory.
- `version` is optional and accepts a string, integer, or float; non-null values are normalized to strings.
- `column_lineage` maps each output column to a list of input column references.
- Input and output values are dataset names/paths. Do not pass full `urn:li:dataset:...` URNs; the client builds URNs from the configured platform and environment.

The operation creates or updates the DataFlow and DataJob, ensures input and output datasets exist, registers job-level input/output relationships, adds dataset-level and field-level lineage when supplied, and emits a DataProcessInstance for each output dataset.

**Return value:** `True` when metadata emission completes; `False` when an exception is caught and `raise_on_error=False`. With `raise_on_error=True`, the original exception is raised.

### `register_dashboard_operation`

Register an application activity or operation associated with a dashboard. This is intended for web applications and interactive services where user actions may read datasets, create exports, or produce derived data.

```python
client.register_dashboard_operation(
    flow_name="web_app_activity",
    dashboard_id="fleet_operations",
    task_id="fleet_portal_activity",
    run_id="export_vehicles_8f12c9",
    execution_ts=1796733900000,
    status="SUCCESS",
    inputs=["analytics/fleet/vehicle_status"],
    outputs_metadata=[
        {
            "path": "exports/fleet/vehicles_2026_12_08",
            "column_lineage": {
                "vehicle_id": ["vehicle_status.vehicle_id"],
                "status": ["vehicle_status.status"],
            },
        }
    ],
    raise_on_error=True,
)
```

**Parameters**

| Parameter | Description |
|---|---|
| `flow_name` | Shared operational DataFlow name. |
| `dashboard_id` | Dashboard identifier, interpreted using `dashboard_platform` from the configuration. |
| `task_id` | Shared DataJob identifier for the application/dashboard activity type. Reuse it for operations belonging to the same logical activity. |
| `run_id` | Unique identifier for this individual operation. |
| `execution_ts` | Execution timestamp. Accepts Unix milliseconds, an ISO 8601 string, or a `datetime`; naive datetimes are interpreted as UTC. |
| `status` | `SUCCESS` is recorded as success; other values are treated as failure. |
| `inputs` | Dataset names/paths consumed by the operation. |
| `outputs_metadata` | Optional output dataset metadata using the same `path` / `column_lineage` structure described above. |
| `raise_on_error` | Controls whether exceptions are returned as `False` or propagated. |

Calls using the same `flow_name` and `task_id` reuse the same DataFlow and DataJob. Each `run_id` identifies a separate operational event. The dashboard's dataset-consumption relationships are maintained independently from the operational DataFlow/DataJob metadata. A custom property records the DataFlow URN on the dashboard; that custom property is descriptive metadata, not a native graph edge.

**Return value:** `True` on success, `False` on a caught error unless `raise_on_error=True`.

### `register_quality_assertion`

Register a custom data-quality rule for a dataset and publish its result.

```python
assertion_urn = client.register_quality_assertion(
    dataset="analytics/customer_metrics",
    rule_name="customer_id_not_null",
    status="SUCCESS",
    description="Customer identifier must always be populated.",
    affected_rows=0,
    total_rows=125000,
    logic="customer_id IS NOT NULL",
    external_url="https://quality.example/runs/12345",
    timestamp_ms=1796733900000,
    raise_on_error=True,
)
```

| Parameter | Description |
|---|---|
| `dataset` | Dataset name/path, not a DataHub URN. |
| `rule_name` | Stable name for the rule. The same dataset/rule pair identifies the same assertion. |
| `status` | `SUCCESS` records a successful result; other values record a failure. |
| `description` | Human-readable rule description. |
| `affected_rows` | Number of rows that violated the rule, when available. |
| `total_rows` | Number of rows evaluated, when available. |
| `logic` | Human-readable or executable rule expression stored as assertion metadata. |
| `external_url` | Optional link to the originating quality report or run. |
| `timestamp_ms` | Assertion-run timestamp in Unix milliseconds. |
| `raise_on_error` | Propagate errors when enabled; otherwise log and return `None`. |

The method ensures the dataset exists, creates or updates a custom assertion, and emits an assertion-run result. Row counts and an external URL are optional.

**Return value:** Assertion URN on success; `None` on a caught error unless `raise_on_error=True`.

### `register_dataset_incident`

Register an incident associated with a dataset. This can be used when a monitoring rule, pipeline, API, or polling service detects an operational or data-quality problem.

```python
incident_urn = client.register_dataset_incident(
    dataset="analytics/customer_metrics",
    title="Customer metrics are incomplete",
    description="The latest partition contains missing customer records.",
    incident_type="CUSTOM",
    custom_type="DATA_QUALITY",
    priority="HIGH",
    source_type="MANUAL",
    source_urn=None,
    started_at=1796733900000,
    raise_on_error=True,
)
```

| Parameter | Description |
|---|---|
| `dataset` | Dataset name/path associated with the incident. |
| `title` | Incident title. |
| `description` | Incident details. |
| `incident_type` | DataHub incident type name; defaults to `CUSTOM`. |
| `custom_type` | Optional custom incident type label. |
| `priority` | Priority label. The public API default is `HIGH`. |
| `source_type` | Incident source type; defaults to `MANUAL`. |
| `source_urn` | Optional URN identifying the source entity. |
| `started_at` | Optional incident start timestamp in milliseconds. |
| `raise_on_error` | Propagate errors when enabled; otherwise log and return `None`. |

**Return value:** Incident URN on success; `None` on a caught error unless `raise_on_error=True`.

## Column lineage

The project includes lineage extractors in `datahub_client.column_lineage` for supported dataframe engines:

```python
from datahub_client.column_lineage import (
    build_sql_column_lineage,
    build_spark_column_lineage,
    build_polars_column_lineage,
)
```

### SQL

`build_sql_column_lineage(sql, schema=None, dialect=None)` extracts output-column to source-column mappings from a SQL query. It uses SQLGlot to parse the query, so the SQL dialect can be specified when the query uses dialect-specific syntax. The optional `schema` argument supplies table schemas to the parser when needed to resolve column references.

```python
from datahub_client.column_lineage import build_sql_column_lineage

sql = """
SELECT
    c.customer_id,
    COUNT(o.order_id) AS order_count,
    SUM(o.amount) AS total_spend
FROM customers AS c
LEFT JOIN orders AS o
    ON c.customer_id = o.customer_id
GROUP BY c.customer_id
"""

lineage = build_sql_column_lineage(
    sql,
    dialect="postgres",
)
```

The result maps each selected output column to the source-column references identified in the query. Use the dialect name supported by SQLGlot for the SQL engine in use (for example, `postgres`, `spark`, or `snowflake`). If the query contains ambiguous or otherwise unresolved references, provide the relevant schema where supported rather than assuming a source mapping.

### Spark

`build_spark_column_lineage(dataframe)` derives output-column to source-column mappings from the analyzed Spark Catalyst logical plan. It uses Spark's JVM plan structures through Py4J; it does not parse the textual plan or manufacture a mapping when a column cannot be resolved.

```python
lineage = build_spark_column_lineage(result_df)
```

### Polars

`build_polars_column_lineage(lazy_frame)` inspects the unoptimized Polars logical plan. It does not collect the LazyFrame. When the plan does not expose a source dataset identity, the extractor returns column names rather than inventing dataset names.

```python
lineage = build_polars_column_lineage(result_lf)
```

### Passing lineage to the client

All three extractors return a mapping suitable for the `column_lineage` field of an output metadata item:

```python
outputs_metadata = [
    {
        "path": "analytics/fleet/daily_metrics",
        "column_lineage": lineage,
    }
]
```

The client uses this mapping to publish fine-grained dataset field lineage. The extractor itself does not register anything in DataHub; it only computes the mapping.

## Integration patterns

The client is framework-agnostic. It does not need to own the pipeline scheduler, web framework, API server, or polling loop. Call its registration methods from the application code at the appropriate lifecycle point.

### Batch and orchestrated pipelines

For Airflow, another orchestrator, or a standalone Python job:

1. Create/reuse a `DatahubClient` using application configuration.
2. Record the start timestamp.
3. Run the job and identify its input and output dataset paths.
4. Extract column lineage if the transformation engine is supported and lineage is available.
5. After the job completes, call `register_pipeline_run()` with the final status and timestamps.

A minimal pattern:

```python
import time

start_time_ms = int(time.time() * 1000)
status = "SUCCESS"

try:
    # Execute the pipeline and materialize its output.
    run_customer_pipeline()
except Exception:
    status = "FAILURE"
    raise
finally:
    execution_ts_ms = int(time.time() * 1000)
    client.register_pipeline_run(
        dag_id="customer_pipeline",
        task_id="build_customer_metrics",
        flow_name="customer_analytics",
        airflow_run_id=run_id,
        execution_ts=str(execution_ts_ms),
        start_time=start_time_ms,
        inputs=["raw/customers", "raw/orders"],
        outputs_metadata=[{"path": "analytics/customer_metrics"}],
        status=status,
        raise_on_error=False,
    )
```

In production code, decide explicitly whether a metadata-registration failure should fail the business job. Use `raise_on_error=True` when metadata publication is mandatory; otherwise keep it non-blocking and rely on logs/monitoring.

### SQL transformations

For SQL-based transformations, extract lineage from the statement that produces the output dataset and pass the result to `register_pipeline_run()` (or `register_dashboard_operation()` when the operation belongs to an application activity):

```python
from datahub_client.column_lineage import build_sql_column_lineage

sql = "SELECT customer_id, SUM(amount) AS total_spend FROM orders GROUP BY customer_id"
lineage = build_sql_column_lineage(sql, dialect="postgres")

client.register_pipeline_run(
    dag_id="customer_metrics",
    task_id="aggregate_customer_metrics",
    flow_name="customer_analytics",
    airflow_run_id=run_id,
    execution_ts=str(execution_ts_ms),
    inputs=["raw/orders"],
    outputs_metadata=[
        {
            "path": "analytics/customer_metrics",
            "column_lineage": lineage,
        }
    ],
    status="SUCCESS",
)
```

The extractor analyzes SQL text; it does not execute the statement or register metadata by itself. Use the same logical dataset identifiers in `inputs` and `outputs_metadata` that the application uses elsewhere.

### Spark jobs

A Spark cluster is not required for local development. A local Spark session can execute the transformation and provide the analyzed logical plan needed by the lineage extractor.

```python
from pyspark.sql import SparkSession
from datahub_client.column_lineage import build_spark_column_lineage

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("customer_metrics")
    .getOrCreate()
)

try:
    source_df = spark.read.parquet("/data/raw/customers")
    result_df = source_df.groupBy("country").count()
    lineage = build_spark_column_lineage(result_df)
    result_df.write.mode("overwrite").parquet("/data/analytics/customer_counts")

    # Register the run with the actual logical dataset names/paths used in DataHub.
finally:
    spark.stop()
```

Pass the extracted mapping in `outputs_metadata`. The physical local path used by Spark and the logical dataset identifier registered in DataHub may differ; use a consistent naming convention for the identifiers supplied to the client.

### Web applications

Use `register_dashboard_operation()` for meaningful application operations rather than for every HTTP request by default. Suitable events include:

- A user opening or refreshing a data-backed dashboard.
- A user exporting a dataset.
- A user launching a report or analytical operation.
- An application workflow that reads source datasets and produces a derived dataset.

Recommended identity model:

- `flow_name`: one stable DataFlow for the application activity domain, such as `web_app_activity`.
- `task_id`: one stable DataJob per application or operation category, such as `fleet_portal_activity` or `fleet_export`.
- `run_id`: a unique identifier for each individual operation.
- `dashboard_id`: the stable dashboard identifier.

Example inside a service layer after a successful export:

```python
client.register_dashboard_operation(
    flow_name="web_app_activity",
    dashboard_id="fleet_operations",
    task_id="fleet_export",
    run_id=export_operation_id,
    execution_ts=int(time.time() * 1000),
    status="SUCCESS",
    inputs=["analytics/fleet/vehicle_status"],
    outputs_metadata=[{"path": export_dataset_path}],
)
```

For a dashboard view that only consumes datasets and does not create an output dataset, pass `outputs_metadata=[]` and provide the consumed datasets in `inputs`.

Avoid using volatile values such as user IDs, request timestamps, or random values in `flow_name` and `task_id`; those identify reusable DataFlow/DataJob entities. Put per-operation uniqueness in `run_id`. Do not send sensitive user data as metadata.

### APIs and microservices

For an API, place DataHub calls in the application/service layer where the operation's data dependencies and outcome are known. Avoid duplicating registration logic in every route handler.

Typical choices:

- Use `register_dashboard_operation()` when the API operation is part of an application/dashboard activity model.
- Use `register_pipeline_run()` when the API triggers or executes a data-processing job with identifiable inputs and outputs.
- Use `register_quality_assertion()` when the API evaluates a named data-quality rule.
- Use `register_dataset_incident()` when the API detects and reports a dataset incident.

For latency-sensitive request paths, consider publishing metadata asynchronously through the application's existing background-task or message-queue mechanism. The client itself does not provide a queue, retry worker, or web-framework integration layer.

### Polling and ingestion services

A polling service can call the client after each meaningful polling cycle or after it has detected a state change:

- Register a pipeline run when the polling cycle ingests or transforms data into a dataset.
- Register a quality assertion when a check is evaluated.
- Register an incident when a threshold or operational condition indicates a dataset problem.

Use stable dataset names, stable rule names, and unique run identifiers. Avoid creating a new assertion identity for every poll: the same dataset and `rule_name` are intended to represent the same assertion, with each call publishing a new result. Apply the service's own retry, backoff, deduplication, and scheduling policy; these are not implemented by `DatahubClient`.

## Dataset identifiers and timestamps

### Dataset identifiers

Pass dataset names or storage paths, not DataHub URNs. The URN builder uses `dataset_platform` and `environment` from `DataHubConfig` to construct the dataset identity. The current path normalization removes `s3://` and `s3a://`, trims a trailing slash, converts `/` to `.`, and replaces spaces with `-`.

Use the same logical identifier every time the same dataset is referenced. A different platform or environment produces a different DataHub dataset identity.

### Timestamps

- Pipeline `start_time` and `execution_ts` are expected as Unix milliseconds by the current metadata-emission path.
- Dashboard-operation `execution_ts` accepts Unix milliseconds, ISO 8601 strings, or `datetime` objects. Naive datetimes are interpreted as UTC.
- Quality assertion `timestamp_ms` is Unix milliseconds.
- Incident `started_at`, when supplied, is a millisecond timestamp.

Do not pass Unix seconds where milliseconds are expected.

## Error handling and logging

All four public registration methods catch exceptions by default and log them:

- Pipeline and dashboard methods return `False` on failure.
- Quality assertion and incident methods return `None` on failure.
- Set `raise_on_error=True` when the caller must handle the exception directly.

The emitter logs metadata-change proposals when tracing is enabled. The internal `DatahubEmitter` supports `trace` and `trace_file`, but the public `DatahubClient` constructor currently accepts only `config`; tracing configuration is therefore not exposed through the public client constructor.

## Implementation notes

- The public client currently exposes `register_pipeline_run`, `register_dashboard_operation`, `register_quality_assertion`, and `register_dataset_incident`.
- `outputs_metadata` is the preferred pipeline/dashboard output structure. The legacy pipeline `outputs` and `column_lineage` arguments remain accepted for compatibility.
- The current pipeline metadata implementation sets the process-instance orchestrator to the literal value `airflow`, even though `DataHubConfig.dataflow_orchestrator` is configurable. This matters when registering non-Airflow jobs (for example Spark or an ISDF-managed job): the DataFlow URN uses the configured orchestrator, but the pipeline process instance may still be labelled `airflow`. Review this implementation detail before relying on orchestrator attribution for non-Airflow pipeline runs.
- The dashboard-operation implementation uses `config.dataflow_orchestrator` for its process instances.
- The DataHub client does not execute transformations, schedule jobs, manage polling, run quality checks, or create web/API background workers. It publishes metadata supplied by the integrating application.
- The README documents the public API and behavior visible in the current project source. Optional engine integrations should be checked against the installed package version and its declared extras.
