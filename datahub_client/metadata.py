from datahub.emitter.mcp import MetadataChangeProposalWrapper

import time
import uuid

from datahub.metadata.schema_classes import (
    DataFlowInfoClass,
    DataJobInfoClass,
    DashboardInfoClass,
    DashboardKeyClass,
    ChangeAuditStampsClass,
    EdgeClass,
    DatasetPropertiesClass,
    UpstreamLineageClass,
    UpstreamClass,
    DataJobInputOutputClass,
    DatasetLineageTypeClass,
    FineGrainedLineageClass,
    FineGrainedLineageUpstreamTypeClass,
    FineGrainedLineageDownstreamTypeClass,
    SchemaMetadataClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    StringTypeClass,
    SchemalessClass,
    StatusClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
    StructuredPropertyKeyClass,
    StructuredPropertyValueAssignmentClass,
)

from datahub.api.entities.dataprocess.dataprocess_instance import (
    DataProcessInstance,
    InstanceRunResult,
)

from datahub.metadata._urns.urn_defs import DataJobUrn

from datahub_client.config import DataHubConfig

from datahub_client.urn_builder import (
    make_dataset_urn,
    make_dataflow_urn,
    make_datajob_urn,
    make_dashboard_urn,
    make_schema_field_urn,
    get_dataset_platform_urn,
    make_assertion_urn
)

from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    CustomAssertionInfoClass,
    AssertionRunEventClass,
    AssertionResultClass,
    AssertionRunStatusClass,
    AssertionResultTypeClass,
    AssertionTypeClass,
)

from datahub.metadata.schema_classes import (
    IncidentInfoClass,
    IncidentStatusClass,
    IncidentStateClass,
    IncidentStageClass,
    IncidentTypeClass,
    IncidentSourceClass,
    IncidentSourceTypeClass,
    AuditStampClass,
)

# ---------------------------------------------------
# Environment metadata
# ---------------------------------------------------

ENVIRONMENT_PROPERTY_ID = "tracecore.environment"
ENVIRONMENT_PROPERTY_URN = (
    f"urn:li:structuredProperty:{ENVIRONMENT_PROPERTY_ID}"
)


def ensure_environment_property_definition(emitter):
    """Create the TraceCore environment property definition when missing."""
    graph = getattr(emitter, "graph", None)
    if graph is not None:
        existing_definition = graph.get_aspect(
            entity_urn=ENVIRONMENT_PROPERTY_URN,
            aspect_type=StructuredPropertyDefinitionClass,
        )
    else:
        existing_definition = emitter.get_aspect(
            ENVIRONMENT_PROPERTY_URN,
            StructuredPropertyDefinitionClass,
        )

    if existing_definition is not None:
        return

    definition = StructuredPropertyDefinitionClass(
        qualifiedName=ENVIRONMENT_PROPERTY_ID,
        displayName="TraceCore Environment",
        valueType="urn:li:dataType:datahub.string",
        description="Environment in which the DataHub entity is deployed.",
        entityTypes=[
            "urn:li:entityType:datahub.dataset",
            "urn:li:entityType:datahub.dashboard",
            "urn:li:entityType:datahub.dataFlow",
            "urn:li:entityType:datahub.dataJob",
        ],
        cardinality="SINGLE",
        immutable=False,
    )

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=ENVIRONMENT_PROPERTY_URN,
            entityKeyAspect=StructuredPropertyKeyClass(
                id=ENVIRONMENT_PROPERTY_ID
            ),
            aspect=definition,
        )
    )


def ensure_environment_property(emitter, entity_urn, environment):
    """Set the TraceCore environment structured property on an entity.

    Existing structured properties are preserved. The TraceCore environment
    assignment is replaced when the configured environment changes.
    """
    ensure_environment_property_definition(emitter)

    graph = getattr(emitter, "graph", None)
    if graph is not None:
        existing_properties = graph.get_aspect(
            entity_urn=entity_urn,
            aspect_type=StructuredPropertiesClass,
        )
    else:
        existing_properties = emitter.get_aspect(
            entity_urn,
            StructuredPropertiesClass,
        )

    assignments = list(
        existing_properties.properties or []
    ) if existing_properties else []

    for index, assignment in enumerate(assignments):
        if assignment.propertyUrn == ENVIRONMENT_PROPERTY_URN:
            if assignment.values == [environment]:
                return
            assignments[index] = StructuredPropertyValueAssignmentClass(
                propertyUrn=ENVIRONMENT_PROPERTY_URN,
                values=[environment],
            )
            break
    else:
        assignments.append(
            StructuredPropertyValueAssignmentClass(
                propertyUrn=ENVIRONMENT_PROPERTY_URN,
                values=[environment],
            )
        )

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=StructuredPropertiesClass(properties=assignments),
        )
    )


# ---------------------------------------------------
# Utility helpers
# ---------------------------------------------------

def merge_upstreams(existing, new):

    existing_set = set()

    merged = []

    if existing and existing.upstreams:

        for u in existing.upstreams:

            key = (u.dataset, u.type)

            existing_set.add(key)

            merged.append(u)

    for u in new:

        key = (u.dataset, u.type)

        if key not in existing_set:
            merged.append(u)

    return merged


# ---------------------------------------------------
# Dataset display helper
# ---------------------------------------------------

def get_dataset_display_name(path):

    clean_path = (
        path
        .replace("s3://", "")
        .replace("s3a://", "")
        .strip()
        .rstrip("/")
    )

    parts = clean_path.split("/")

    if len(parts) >= 2:
        return "/".join(parts[-2:])

    return parts[-1]


# ---------------------------------------------------
# Schema auto-materialization
# ---------------------------------------------------

def ensure_dataset_schema(
    emitter,
    dataset_urn,
    fields,
    *,
    config: DataHubConfig,
):

    existing_schema = emitter.get_aspect(
        dataset_urn,
        SchemaMetadataClass
    )

    existing_field_paths = set()

    existing_fields = []

    if existing_schema and existing_schema.fields:

        existing_fields = list(
            existing_schema.fields
        )

        existing_field_paths = {
            f.fieldPath
            for f in existing_schema.fields
        }

    new_fields = []

    for field_name in fields:

        if field_name in existing_field_paths:
            continue

        new_fields.append(

            SchemaFieldClass(
                fieldPath=field_name,

                type=SchemaFieldDataTypeClass(
                    type=StringTypeClass()
                ),

                nativeDataType="string",

                nullable=True,
            )
        )

    if not new_fields:
        return

    merged_fields = existing_fields + new_fields

    schema_metadata = SchemaMetadataClass(
        schemaName=dataset_urn,

        platform=get_dataset_platform_urn(config=config),

        version=0,

        hash="",

        platformSchema=SchemalessClass(),

        fields=merged_fields,
    )

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=schema_metadata
        )
    )


def _schema_field_paths(
    emitter,
    dataset_urn,
):
    schema = emitter.get_aspect(
        dataset_urn,
        SchemaMetadataClass
    )

    if not schema or not schema.fields:
        return set()

    return {
        field.fieldPath
        for field in schema.fields
    }


def _candidate_input_urns_for_column(
    emitter,
    input_urns,
    input_col,
):
    if "." in input_col:

        dataset_hint, clean_col = (
            input_col.rsplit(".", 1)
        )

        matching_urns = [
            input_urn
            for input_urn in input_urns
            if dataset_hint in input_urn
        ]

        return (
            matching_urns or input_urns,
            clean_col,
        )

    clean_col = input_col

    matching_urns = [
        input_urn
        for input_urn in input_urns
        if clean_col in _schema_field_paths(
            emitter,
            input_urn,
        )
    ]

    return (
        matching_urns or input_urns,
        clean_col,
    )


# ---------------------------------------------------
# Dataset creation helper
# ---------------------------------------------------

def ensure_dataset(
    emitter,
    dataset_path,
    *,
    config: DataHubConfig,
):

    dataset_urn = make_dataset_urn(
        dataset_path,
        config=config,
    )

    existing_dataset = emitter.get_aspect(
        dataset_urn,
        DatasetPropertiesClass
    )

    display_name = get_dataset_display_name(
        dataset_path
    )

    if existing_dataset:

        dataset_props = DatasetPropertiesClass(
            name=display_name,

            description=(
                existing_dataset.description
            ),

            customProperties=(
                existing_dataset.customProperties
                or {}
            ),
        )

    else:

        dataset_props = DatasetPropertiesClass(
            name=display_name,
            customProperties={}
        )

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=dataset_props
        )
    )

    ensure_entity_active(
        emitter,
        dataset_urn,
    )

    ensure_environment_property(
        emitter,
        dataset_urn,
        config.environment,
    )

    # -----------------------------
    # Ensure default domain
    # -----------------------------

    if not emitter.get_domain(dataset_urn):

        emitter.set_domain(
            entity_urn=dataset_urn,
            domain_name="operational",
        )

    return dataset_urn


def ensure_entity_active(
    emitter,
    entity_urn,
):
    """
    Restore an entity that may have been soft-deleted by the metadata cleaner.

    DataHub soft delete is stored in the Status aspect. Emitting properties,
    lineage, or input/output aspects does not automatically clear
    ``removed=true``, so ingestion must explicitly write ``removed=false`` when
    it materializes entities again.
    """

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=entity_urn,
            aspect=StatusClass(removed=False)
        )
    )

def ensure_dashboard(
    emitter,
    dashboard_id,
    input_dataset_urns,
    flow_urn,
    *,
    config: DataHubConfig,
):
    """Create or update a dashboard and ensure its governance metadata.

    Existing dashboard properties and dataset relationships are preserved.
    The supplied input datasets are merged into the dashboard's native
    ``dashboardInfo.datasetEdges`` relationships.
    """
    dashboard_urn = make_dashboard_urn(
        dashboard_id,
        config=config,
    )

    existing_info = emitter.get_aspect(
        dashboard_urn,
        DashboardInfoClass,
    )

    custom_properties = (
        dict(existing_info.customProperties or {})
        if existing_info
        else {}
    )
    # Keep a descriptive reference to the operational DataFlow. This is a
    # custom property only; it does not create a graph relationship.
    custom_properties["tracecore.dataflow_urn"] = flow_urn

    existing_edges = (
        list(existing_info.datasetEdges or [])
        if existing_info
        else []
    )
    existing_dataset_urns = {
        edge.destinationUrn
        for edge in existing_edges
    }

    for dataset_urn in input_dataset_urns:
        if dataset_urn not in existing_dataset_urns:
            existing_edges.append(
                EdgeClass(destinationUrn=dataset_urn)
            )
            existing_dataset_urns.add(dataset_urn)

    dashboard_info = DashboardInfoClass(
        title=(
            existing_info.title
            if existing_info and existing_info.title
            else dashboard_id
        ),
        description=(
            existing_info.description
            if existing_info and existing_info.description
            else "Dashboard registered by TraceCore"
        ),
        lastModified=(
            existing_info.lastModified
            if existing_info and existing_info.lastModified
            else ChangeAuditStampsClass()
        ),
        customProperties=custom_properties,
        externalUrl=(
            existing_info.externalUrl
            if existing_info
            else None
        ),
        charts=(
            existing_info.charts
            if existing_info
            else []
        ),
        chartEdges=(
            existing_info.chartEdges
            if existing_info
            else None
        ),
        datasets=(
            existing_info.datasets
            if existing_info
            else []
        ),
        datasetEdges=existing_edges,
        dashboards=(
            existing_info.dashboards
            if existing_info
            else []
        ),
        dashboardUrl=(
            existing_info.dashboardUrl
            if existing_info
            else None
        ),
        access=(
            existing_info.access
            if existing_info
            else None
        ),
        lastRefreshed=(
            existing_info.lastRefreshed
            if existing_info
            else None
        ),
    )

    dashboard_identity = dashboard_urn[len("urn:li:dashboard:("):-1]
    dashboard_platform, normalized_dashboard_id = dashboard_identity.split(",", 1)

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=dashboard_urn,
            aspect=DashboardKeyClass(
                dashboardTool=dashboard_platform,
                dashboardId=normalized_dashboard_id,
            ),
        )
    )
    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=dashboard_urn,
            aspect=dashboard_info,
        )
    )

    ensure_entity_active(
        emitter,
        dashboard_urn,
    )
    ensure_environment_property(
        emitter,
        dashboard_urn,
        config.environment,
    )

    if not emitter.get_domain(dashboard_urn):
        emitter.set_domain(
            entity_urn=dashboard_urn,
            domain_name="operational",
        )

    return dashboard_urn


def _execution_timestamp_millis(execution_ts):
    """Convert an execution timestamp to Unix milliseconds.

    Numeric values are interpreted as milliseconds. String values must be
    ISO 8601 timestamps; naive datetimes are interpreted as UTC.
    """
    from datetime import datetime, timezone

    if isinstance(execution_ts, bool):
        raise TypeError("execution_ts must be a timestamp, not bool")

    if isinstance(execution_ts, (int, float)):
        return int(execution_ts)

    if isinstance(execution_ts, str):
        value = execution_ts.strip()
        if value.endswith("Z"):
            value = f"{value[:-1]}+00:00"
        execution_ts = datetime.fromisoformat(value)

    if not isinstance(execution_ts, datetime):
        raise TypeError(
            "execution_ts must be an ISO 8601 string, datetime or Unix milliseconds"
        )

    if execution_ts.tzinfo is None:
        execution_ts = execution_ts.replace(tzinfo=timezone.utc)
    else:
        execution_ts = execution_ts.astimezone(timezone.utc)

    return int(execution_ts.timestamp() * 1000)


def _emit_dashboard_output_lineage(
    emitter,
    input_urns,
    output_metadata,
    *,
    config: DataHubConfig,
):
    """Emit dataset and optional column lineage for dashboard-produced data."""
    output_urn = ensure_dataset(
        emitter,
        output_metadata["path"],
        config=config,
    )
    column_lineage = output_metadata.get("column_lineage")

    if column_lineage is None:
        column_lineage = {}

    if not isinstance(column_lineage, dict):
        raise TypeError("output column_lineage must be a dict")

    dataset_fields_map = {}
    fine_lineages = []

    for output_column, input_columns in column_lineage.items():
        if not isinstance(output_column, str):
            raise TypeError("output column names must be strings")
        if not isinstance(input_columns, (list, tuple)):
            raise TypeError(
                f"column lineage for {output_column!r} must be a list or tuple"
            )

        dataset_fields_map.setdefault(output_urn, set()).add(output_column)
        upstream_fields = []

        for input_column in input_columns:
            if not isinstance(input_column, str):
                raise TypeError("input column names must be strings")

            candidate_urns, clean_column = _candidate_input_urns_for_column(
                emitter,
                input_urns,
                input_column,
            )
            for input_urn in candidate_urns:
                dataset_fields_map.setdefault(input_urn, set()).add(clean_column)
                upstream_fields.append(
                    make_schema_field_urn(input_urn, clean_column)
                )

        if upstream_fields:
            fine_lineages.append(
                FineGrainedLineageClass(
                    upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                    upstreams=upstream_fields,
                    downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                    downstreams=[
                        make_schema_field_urn(output_urn, output_column)
                    ],
                )
            )

    for dataset_urn, fields in dataset_fields_map.items():
        ensure_dataset_schema(
            emitter=emitter,
            dataset_urn=dataset_urn,
            fields=fields,
            config=config,
        )

    new_upstreams = [
        UpstreamClass(
            dataset=input_urn,
            type=DatasetLineageTypeClass.TRANSFORMED,
        )
        for input_urn in input_urns
    ]
    existing_lineage = emitter.get_aspect(
        output_urn,
        UpstreamLineageClass,
    )
    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=output_urn,
            aspect=UpstreamLineageClass(
                upstreams=merge_upstreams(existing_lineage, new_upstreams),
                fineGrainedLineages=fine_lineages or None,
            ),
        )
    )
    return output_urn


def emit_dashboard_operation(
    emitter,
    flow_name,
    dashboard_id,
    task_id,
    run_id,
    execution_ts,
    status=None,
    inputs=None,
    outputs_metadata=None,
    *,
    config: DataHubConfig,
):
    """Emit one application activity run under a shared DataFlow/DataJob.

    Calls using the same ``flow_name`` and ``task_id`` reuse the same DataFlow
    and DataJob. Each ``run_id`` identifies an individual operational event.
    Dashboard-to-dataset consumption lineage is maintained independently.
    """
    inputs = list(inputs or [])
    outputs_metadata = list(outputs_metadata or [])
    timestamp_millis = _execution_timestamp_millis(execution_ts)

    flow_urn = make_dataflow_urn(
        flow_name,
        config=config,
    )
    existing_flow = emitter.get_aspect(flow_urn, DataFlowInfoClass)
    if not existing_flow:
        flow_name_from_urn = flow_urn.split(",")[1]
        emitter.emit(
            MetadataChangeProposalWrapper(
                entityUrn=flow_urn,
                aspect=DataFlowInfoClass(
                    name=flow_name_from_urn.replace("_", " ").title(),
                    customProperties={},
                ),
            )
        )
    ensure_entity_active(emitter, flow_urn)
    ensure_environment_property(emitter, flow_urn, config.environment)
    if not emitter.get_domain(flow_urn):
        emitter.set_domain(entity_urn=flow_urn, domain_name="operational")

    input_urns = [
        ensure_dataset(emitter, input_path, config=config)
        for input_path in inputs
    ]
    dashboard_urn = ensure_dashboard(
        emitter,
        dashboard_id,
        input_urns,
        flow_urn,
        config=config,
    )

    output_urns = []
    for output_metadata in outputs_metadata:
        if not isinstance(output_metadata, dict):
            raise TypeError("each outputs_metadata item must be a dict")
        if "path" not in output_metadata:
            raise ValueError("outputs_metadata requires 'path'")
        output_urns.append(
            _emit_dashboard_output_lineage(
                emitter,
                input_urns,
                output_metadata,
                config=config,
            )
        )

    job_urn = make_datajob_urn(
        task_id,
        flow_name,
        config=config,
    )
    existing_job = emitter.get_aspect(job_urn, DataJobInfoClass)
    custom_properties = (
        dict(existing_job.customProperties or {})
        if existing_job
        else {}
    )
    custom_properties["tracecore.dashboard_urn"] = dashboard_urn
    job_info = DataJobInfoClass(
        name=(existing_job.name if existing_job else task_id),
        type=(existing_job.type if existing_job else "BATCH"),
        description=(existing_job.description if existing_job else None),
        externalUrl=(existing_job.externalUrl if existing_job else None),
        flowUrn=flow_urn,
        customProperties=custom_properties,
    )
    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=job_info,
        )
    )
    ensure_entity_active(emitter, job_urn)
    ensure_environment_property(emitter, job_urn, config.environment)
    if not emitter.get_domain(job_urn):
        emitter.set_domain(entity_urn=job_urn, domain_name="operational")

    # Keep the DataJob-level I/O as the union of all operations registered
    # against this task. A later event (for example, a login with no inputs)
    # must not erase datasets registered by an earlier export operation.
    existing_io = emitter.get_aspect(
        job_urn,
        DataJobInputOutputClass,
    )
    merged_input_urns = list(
        dict.fromkeys(
            (list(existing_io.inputDatasets or []) if existing_io else [])
            + input_urns
        )
    )
    merged_output_urns = list(
        dict.fromkeys(
            (list(existing_io.outputDatasets or []) if existing_io else [])
            + output_urns
        )
    )
    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=DataJobInputOutputClass(
                inputDatasets=merged_input_urns,
                outputDatasets=merged_output_urns,
            ),
        )
    )

    instance = DataProcessInstance(
        id=run_id,
        orchestrator=config.dataflow_orchestrator,
        cluster=config.dataflow_cluster,
        template_urn=DataJobUrn.from_string(job_urn),
        inlets=input_urns,
        outlets=output_urns,
    )
    result = (
        InstanceRunResult.SUCCESS
        if status == "SUCCESS"
        else InstanceRunResult.FAILURE
    )
    instance.emit_process_start(
        emitter=emitter,
        start_timestamp_millis=timestamp_millis,
        attempt=1,
        emit_template=False,
        materialize_iolets=False,
    )
    instance.emit_process_end(
        emitter=emitter,
        end_timestamp_millis=timestamp_millis,
        result=result,
        attempt=1,
        start_timestamp_millis=timestamp_millis,
    )

    return dashboard_urn


def build_instance_id(
    airflow_run_id,
    start_time,
    dataset_version,
):

    base = (
        f"{airflow_run_id}"
        f"_{start_time}"
    )

    if dataset_version:

        return (
            f"{base}"
            f"__version_"
            f"{dataset_version}"
        )

    return base

# ---------------------------------------------------
# Main emission function
# ---------------------------------------------------

def emit_pipeline_metadata(
    emitter,
    dag_id,
    task_id,
    flow_name=None,
    airflow_run_id=None,
    execution_ts=None,
    inputs=None,
    outputs_metadata=None,
    status=None,
    start_time=None,
    *,
    config: DataHubConfig,
):
    """Emit DataHub metadata for one pipeline run.

    Each output metadata item contains its dataset path, optional version and
    resolved output-specific column lineage.
    """

    inputs = inputs or []
    outputs_metadata = outputs_metadata or []

    job_name = task_id

    flow_urn = make_dataflow_urn(
        flow_name,
        config=config,
    )

    job_urn = make_datajob_urn(
        job_name,
        flow_name,
        config=config,
    )

    # ==================================================
    # DATAFLOW
    # ==================================================

    existing_flow = emitter.get_aspect(
        flow_urn,
        DataFlowInfoClass
    )

    logical_name = flow_urn.split(",")[1]

    pretty_flow_name = (
        logical_name
        .replace("_", " ")
        .title()
    )

    if not existing_flow:

        flow_info = DataFlowInfoClass(
            name=pretty_flow_name,
            customProperties={}
        )

        emitter.emit(
            MetadataChangeProposalWrapper(
                entityUrn=flow_urn,
                aspect=flow_info
            )
        )

    ensure_entity_active(
        emitter,
        flow_urn,
    )

    ensure_environment_property(
        emitter,
        flow_urn,
        config.environment,
    )

    # -----------------------------
    # Ensure default domain
    # -----------------------------

    if not emitter.get_domain(flow_urn):

        emitter.set_domain(
            entity_urn=flow_urn,
            domain_name="operational",
        )

    # ==================================================
    # DATAJOB
    # ==================================================

    existing_job = emitter.get_aspect(
        job_urn,
        DataJobInfoClass
    )

    if existing_job:

        job_info = DataJobInfoClass(
            name=existing_job.name,
            type=existing_job.type,
            description=existing_job.description,
            externalUrl=existing_job.externalUrl,
            flowUrn=flow_urn,
            customProperties=(
                existing_job.customProperties
                or {}
            ),
        )

    else:

        job_info = DataJobInfoClass(
            name=job_name,
            type="BATCH",
            flowUrn=flow_urn,
            customProperties={},
        )

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=job_info
        )
    )

    ensure_entity_active(
        emitter,
        job_urn,
    )

    ensure_environment_property(
        emitter,
        job_urn,
        config.environment,
    )

    # -----------------------------
    # Ensure default domain
    # -----------------------------

    if not emitter.get_domain(job_urn):

        emitter.set_domain(
            entity_urn=job_urn,
            domain_name="operational",
        )

    # ==================================================
    # DATASETS
    # ==================================================

    input_urns = []

    for input_path in inputs:

        input_urns.append(

            ensure_dataset(
                emitter,
                input_path,
                config=config,
            )
        )

    output_urns = []

    for output_meta in outputs_metadata:

        output_path = output_meta["path"]

        output_urns.append(

            ensure_dataset(
                emitter,
                output_path,
                config=config,
            )
        )

    # ==================================================
    # PIPELINE LINEAGE
    # ==================================================

    emitter.emit(
        MetadataChangeProposalWrapper(
            entityUrn=job_urn,

            aspect=DataJobInputOutputClass(
                inputDatasets=input_urns,
                outputDatasets=output_urns
            )
        )
    )

    # ==================================================
    # OUTPUT-CENTRIC LINEAGE
    # ==================================================

    for output_meta in outputs_metadata:

        output_path = output_meta["path"]

        output_urn = make_dataset_urn(
            output_path,
            config=config,
        )

        column_lineage = (
            output_meta.get(
                "column_lineage",
                {}
            )
        )

        # -------------------------------------------------
        # AUTO SCHEMA
        # -------------------------------------------------

        dataset_fields_map = {}

        for output_col, input_cols in (
            column_lineage.items()
        ):

            dataset_fields_map.setdefault(
                output_urn,
                set()
            ).add(output_col)

            for input_col in input_cols:

                candidate_input_urns, clean_input_col = (
                    _candidate_input_urns_for_column(
                        emitter,
                        input_urns,
                        input_col,
                    )
                )

                for input_urn in candidate_input_urns:

                    dataset_fields_map.setdefault(
                        input_urn,
                        set()
                    ).add(clean_input_col)

        for dataset_urn, fields in (
            dataset_fields_map.items()
        ):

            ensure_dataset_schema(
                emitter=emitter,
                dataset_urn=dataset_urn,
                fields=fields,
                config=config,
            )

        # -------------------------------------------------
        # FIELD LINEAGE
        # -------------------------------------------------

        fine_lineages = []

        for output_col, input_cols in (
            column_lineage.items()
        ):

            upstream_fields = []

            for col in input_cols:

                candidate_input_urns, clean_col = (
                    _candidate_input_urns_for_column(
                        emitter,
                        input_urns,
                        col,
                    )
                )

                for input_urn in candidate_input_urns:

                    upstream_fields.append(
                        make_schema_field_urn(
                            input_urn,
                            clean_col
                        )
                    )

            fine_lineages.append(

                FineGrainedLineageClass(
                    upstreamType=(
                        FineGrainedLineageUpstreamTypeClass.FIELD_SET
                    ),

                    upstreams=upstream_fields,

                    downstreamType=(
                        FineGrainedLineageDownstreamTypeClass.FIELD
                    ),

                    downstreams=[
                        make_schema_field_urn(
                            output_urn,
                            output_col
                        )
                    ],

                )
            )

        # -------------------------------------------------
        # DATASET LINEAGE
        # -------------------------------------------------

        new_upstreams = [
            UpstreamClass(
                dataset=input_urn,
                type=DatasetLineageTypeClass.TRANSFORMED
            )
            for input_urn in input_urns
        ]

        existing_lineage = emitter.get_aspect(
            output_urn,
            UpstreamLineageClass
        )

        merged_upstreams = merge_upstreams(
            existing_lineage,
            new_upstreams
        )

        emitter.emit(
            MetadataChangeProposalWrapper(
                entityUrn=output_urn,
                aspect=UpstreamLineageClass(
                    upstreams=merged_upstreams,
                    fineGrainedLineages=(
                        fine_lineages
                        if fine_lineages
                        else None
                    )
                )
            )
        )

    # ==================================================
    # RUN
    # ==================================================

    datajob_urn = DataJobUrn.from_string(
        job_urn
    )

    result = (
        InstanceRunResult.FAILURE
        if status != "SUCCESS"
        else InstanceRunResult.SUCCESS
    )


    for output_meta in outputs_metadata:

        version = output_meta.get("version")

        output_urn = make_dataset_urn(
            output_meta["path"],
            config=config,
        )

        instance = DataProcessInstance(

            id=build_instance_id(
                airflow_run_id,
                start_time,
                version,
            ),

            orchestrator="airflow",

            cluster=config.dataflow_cluster,

            template_urn=datajob_urn,

            inlets=input_urns,

            outlets=[output_urn],
        )

        instance.emit_process_start(

            emitter=emitter,

            start_timestamp_millis=start_time,

            attempt=1,

            emit_template=False,

            materialize_iolets=False,
        )

        instance.emit_process_end(

            emitter=emitter,

            end_timestamp_millis=execution_ts,

            result=result,

            attempt=1,

            start_timestamp_millis=start_time,
        )

def ensure_assertion(
    emitter,
    dataset_path,
    rule_name,
    description=None,
    logic=None,
    *,
    config: DataHubConfig,
):

    dataset_urn = make_dataset_urn(dataset_path, config=config)

    assertion_urn = make_assertion_urn(
        dataset_path,
        rule_name,
    )

    assertion = AssertionInfoClass(

        type=AssertionTypeClass.CUSTOM,

        description=description,

        customAssertion=CustomAssertionInfoClass(

            type=rule_name,

            entity=dataset_urn,

            logic=logic,
        ),
    )

    emitter.emit(

        MetadataChangeProposalWrapper(

            entityUrn=assertion_urn,

            aspect=assertion,
        )
    )

    ensure_entity_active(
        emitter,
        assertion_urn,
    )

    return assertion_urn

def emit_assertion_run(
    emitter,
    assertion_urn,
    dataset_urn,
    status,
    timestamp_ms,
    affected_rows=None,
    total_rows=None,
    external_url=None,
):

    native_results = {}

    if affected_rows is not None:
        native_results["affected_rows"] = str(
            affected_rows
        )

    if total_rows is not None:
        native_results["total_rows"] = str(
            total_rows
        )

    result = AssertionResultClass(

        type=(
            AssertionResultTypeClass.SUCCESS
            if status == "SUCCESS"
            else AssertionResultTypeClass.FAILURE
        ),

        rowCount=total_rows,

        unexpectedCount=affected_rows,

        nativeResults=native_results or None,

        externalUrl=external_url,
    )

    event = AssertionRunEventClass(

        timestampMillis=timestamp_ms,

        runId=str(timestamp_ms),

        assertionUrn=assertion_urn,

        asserteeUrn=dataset_urn,

        status=AssertionRunStatusClass.COMPLETE,

        result=result,
    )

    emitter.emit(

        MetadataChangeProposalWrapper(

            entityUrn=assertion_urn,

            aspect=event,
        )
    )

def emit_quality_assertion(
    emitter,
    dataset,
    rule_name,
    status,
    description=None,
    affected_rows=None,
    total_rows=None,
    logic=None,
    external_url=None,
    timestamp_ms=None,
    *,
    config: DataHubConfig,
):

    dataset_urn = ensure_dataset(
        emitter,
        dataset,
        config=config,
    )

    assertion_urn = ensure_assertion(

        emitter=emitter,

        dataset_path=dataset,

        rule_name=rule_name,

        description=description,

        logic=logic,

        config=config,
    )

    emit_assertion_run(

        emitter=emitter,

        assertion_urn=assertion_urn,

        dataset_urn=dataset_urn,

        status=status,

        timestamp_ms=timestamp_ms,

        affected_rows=affected_rows,

        total_rows=total_rows,

        external_url=external_url,
    )

    return assertion_urn

def emit_dataset_incident(
    emitter,
    dataset,
    title,
    description,
    incident_type="CUSTOM",
    custom_type=None,
    priority="HIGH",
    source_type="MANUAL",
    source_urn=None,
    started_at=None,
    *,
    config: DataHubConfig,
):

    dataset_urn = ensure_dataset(
        emitter,
        dataset,
        config=config,
    )

    priority_map = {
        "CRITICAL": 0,
        "HIGH": 1,
        "MEDIUM": 2,
        "LOW": 3,
    }

    incident_urn = f"urn:li:incident:{uuid.uuid4()}"

    incident = IncidentInfoClass(

        type=getattr(
            IncidentTypeClass,
            incident_type.upper(),
        ),

        customType=custom_type,

        title=title,

        description=description,

        entities=[
            dataset_urn
        ],

        priority=priority_map.get(
            priority.upper(),
            3,
        ),

        status=IncidentStatusClass(

            state=IncidentStateClass.ACTIVE,
            stage=IncidentStageClass.TRIAGE,
            lastUpdated=AuditStampClass(
                actor="urn:li:corpuser:datahub",
                time=int(time.time() * 1000),
            ),
        ),

        created=AuditStampClass(

            actor="urn:li:corpuser:datahub",

            time=int(
                time.time() * 1000
            ),
        ),

        source=IncidentSourceClass(

            type=getattr(
                IncidentSourceTypeClass,
                source_type.upper(),
            ),

            sourceUrn=source_urn,
        ),

        startedAt=started_at,
    )

    emitter.emit(

        MetadataChangeProposalWrapper(

            entityUrn=incident_urn,

            aspect=incident,
        )
    )

    return incident_urn