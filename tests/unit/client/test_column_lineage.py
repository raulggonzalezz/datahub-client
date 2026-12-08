"""Unit tests for Spark and Polars column lineage extraction."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest

from datahub_client import column_lineage


class FakeScalaSeq:
    """Provide the iterator interface exposed by Scala collections."""

    def __init__(self, values):
        self._values = list(values)

    def iterator(self):
        return FakeScalaIterator(self._values)


class FakeScalaIterator:
    """Iterate over values using the Py4J/Scala collection protocol."""

    def __init__(self, values):
        self._values = list(values)
        self._index = 0

    def hasNext(self):
        return self._index < len(self._values)

    def next(self):
        value = self._values[self._index]
        self._index += 1
        return value


class FakeExprId:
    """Represent a Spark expression identifier."""

    def __init__(self, value):
        self._value = value

    def id(self):
        return self._value


class FakeAttribute:
    """Represent a Catalyst attribute reference."""

    def __init__(self, name, expr_id, qualifier=()):
        self._name = name
        self._expr_id = expr_id
        self._qualifier = FakeScalaSeq(qualifier)

    def name(self):
        return self._name

    def exprId(self):
        return FakeExprId(self._expr_id)

    def qualifier(self):
        return self._qualifier

    def __str__(self):
        return self._name


class FakeExpression:
    """Represent a named Spark expression and its references."""

    def __init__(self, expr_id=None, references=(), children=()):
        self._expr_id = expr_id
        self._references = FakeScalaSeq(references)
        self._children = FakeScalaSeq(children)

    def exprId(self):
        if self._expr_id is None:
            raise AttributeError("Expression has no exprId")
        return FakeExprId(self._expr_id)

    def references(self):
        return self._references

    def children(self):
        return self._children


class FakePlanNode:
    """Represent a Catalyst logical-plan node."""

    def __init__(
        self,
        name,
        output=(),
        children=(),
        expressions=(),
    ):
        self._name = name
        self._output = FakeScalaSeq(output)
        self._children = FakeScalaSeq(children)
        self._expressions = FakeScalaSeq(expressions)

    def nodeName(self):
        return self._name

    def output(self):
        return self._output

    def children(self):
        return self._children

    def expressions(self):
        return self._expressions


class FakeSparkDataFrame:
    """Expose the analyzed logical plan through the Spark DataFrame API."""

    def __init__(self, plan):
        self._jdf = SimpleNamespace(
            queryExecution=lambda: SimpleNamespace(analyzed=lambda: plan)
        )


class FakeLazyFrame:
    """Stand-in for polars.LazyFrame without requiring Polars."""

    def __init__(self, plan, columns):
        self._plan = plan
        self._columns = columns

    def explain(self, format="plain", optimized=False):
        return self._plan

    def collect_schema(self):
        return SimpleNamespace(names=lambda: list(self._columns))


@pytest.fixture
def fake_polars(monkeypatch):
    """Install a minimal Polars module for isolated LazyFrame tests."""
    module = ModuleType("polars")
    module.LazyFrame = FakeLazyFrame
    monkeypatch.setitem(sys.modules, "polars", module)
    return module


def test_unique_preserves_order_and_removes_empty_and_duplicates():
    assert column_lineage._unique(
        ["amount", "", "region", "amount", None, "region"]
    ) == ["amount", "region"]


def test_scala_items_reads_py4j_iterator():
    values = FakeScalaSeq(["a", "b", "c"])

    assert column_lineage._scala_items(values) == ["a", "b", "c"]


def test_scala_items_falls_back_to_python_iteration():
    assert column_lineage._scala_items(["a", "b"]) == ["a", "b"]


def test_scala_items_returns_empty_list_for_unreadable_collection():
    class BrokenCollection:
        def iterator(self):
            raise RuntimeError("not iterable")

        def __iter__(self):
            raise RuntimeError("not iterable")

    assert column_lineage._scala_items(BrokenCollection()) == []


def test_attribute_qualifier_builds_fully_qualified_name():
    attribute = FakeAttribute("amount", 1, ("sales", "orders"))

    assert column_lineage._attribute_qualifier(attribute) == "sales.orders"
    assert column_lineage._spark_leaf_source(None, attribute) == "sales.orders.amount"


def test_spark_tree_lineage_resolves_project_alias_to_leaf_source():
    source = FakeAttribute("amount", 1, ("orders",))
    output = FakeAttribute("total", 2)
    leaf = FakePlanNode("LogicalRelation", output=[source])
    expression = FakeExpression(expr_id=2, references=[source])
    project = FakePlanNode(
        "Project",
        output=[output],
        children=[leaf],
        expressions=[expression],
    )

    assert column_lineage._spark_tree_lineage(project) == {
        "2": ["orders.amount"]
    }


def test_spark_tree_lineage_resolves_multiple_expression_references():
    amount = FakeAttribute("amount", 1, ("orders",))
    tax = FakeAttribute("tax", 2, ("orders",))
    total = FakeAttribute("total", 3)
    leaf = FakePlanNode("LogicalRelation", output=[amount, tax])
    expression = FakeExpression(expr_id=3, references=[amount, tax])
    project = FakePlanNode(
        "Project",
        output=[total],
        children=[leaf],
        expressions=[expression],
    )

    assert column_lineage._spark_tree_lineage(project) == {
        "3": ["orders.amount", "orders.tax"]
    }


def test_spark_tree_lineage_preserves_lineage_through_passthrough_node():
    source = FakeAttribute("amount", 1, ("orders",))
    leaf = FakePlanNode("LogicalRelation", output=[source])
    filter_node = FakePlanNode(
        "Filter",
        output=[source],
        children=[leaf],
    )

    assert column_lineage._spark_tree_lineage(filter_node) == {
        "1": ["orders.amount"]
    }


def test_spark_tree_lineage_adds_subquery_alias_qualifier():
    source = FakeAttribute("amount", 1)
    leaf = FakePlanNode("LogicalRelation", output=[source])
    aliased = FakeAttribute("amount", 1, ("orders_alias",))
    alias_node = FakePlanNode(
        "SubqueryAlias",
        output=[aliased],
        children=[leaf],
    )

    assert column_lineage._spark_tree_lineage(alias_node) == {
        "1": ["orders_alias.amount"]
    }


def test_spark_tree_lineage_omits_literal_expression_without_references():
    literal_output = FakeAttribute("constant_value", 2)
    leaf = FakePlanNode("OneRowRelation", output=[])
    literal = FakeExpression(expr_id=2)
    project = FakePlanNode(
        "Project",
        output=[literal_output],
        children=[leaf],
        expressions=[literal],
    )

    assert column_lineage._spark_tree_lineage(project) == {}


def test_spark_tree_lineage_omits_unresolved_non_leaf_output():
    child_attribute = FakeAttribute("amount", 1)
    child = FakePlanNode("LogicalRelation", output=[child_attribute])
    unresolved_output = FakeAttribute("derived", 99)
    parent = FakePlanNode(
        "UnknownOperator",
        output=[unresolved_output],
        children=[child],
    )

    assert column_lineage._spark_tree_lineage(parent) == {}


def test_spark_tree_lineage_uses_leaf_attributes_as_sources():
    source_a = FakeAttribute("amount", 1)
    source_b = FakeAttribute("region", 2)
    leaf = FakePlanNode("LogicalRelation", output=[source_a, source_b])

    assert column_lineage._spark_tree_lineage(leaf) == {
        "1": ["amount"],
        "2": ["region"],
    }


def test_spark_public_lineage_returns_only_resolved_output_columns():
    source = FakeAttribute("amount", 1, ("orders",))
    total = FakeAttribute("total", 2)
    leaf = FakePlanNode("LogicalRelation", output=[source])
    project = FakePlanNode(
        "Project",
        output=[total],
        children=[leaf],
        expressions=[FakeExpression(expr_id=2, references=[source])],
    )
    dataframe = FakeSparkDataFrame(project)

    assert column_lineage.build_spark_column_lineage(dataframe) == {
        "total": ["orders.amount"]
    }


def test_build_spark_column_lineage_wraps_plan_errors():
    dataframe = SimpleNamespace(
        _jdf=SimpleNamespace(
            queryExecution=Mock(side_effect=ValueError("invalid query"))
        )
    )

    with pytest.raises(
        RuntimeError,
        match="Unable to extract Spark column lineage from the analyzed Catalyst",
    ):
        column_lineage.build_spark_column_lineage(dataframe)


def test_polars_extract_columns_supports_single_and_double_quotes():
    expression = 'col("amount") + col(\'tax\') + col("amount")'

    assert column_lineage._polars_extract_columns(expression) == [
        "amount",
        "tax",
    ]


def test_polars_output_name_uses_last_alias():
    expression = 'col("amount").alias("net").alias("total")'

    assert column_lineage._polars_output_name(expression) == "total"


def test_polars_output_name_returns_column_name_for_direct_projection():
    assert column_lineage._polars_output_name('col("region")') == "region"


def test_split_top_level_ignores_nested_commas_and_quoted_commas():
    expression = 'concat_str([col("first"), col("last")], separator=",").alias("name"), col("region")'

    assert column_lineage._split_top_level(expression) == [
        'concat_str([col("first"), col("last")], separator=",").alias("name")',
        'col("region")',
    ]


def test_polars_extract_bracket_blocks_balances_nested_brackets():
    plan = (
        'SELECT [concat_str([col("first"), col("last")], '
        'separator=",").alias("name"), col("region")]\n'
        'DF ["first", "last", "region"]'
    )

    blocks = column_lineage._polars_extract_bracket_blocks(
        plan,
        r"\bSELECT\s*\[",
    )

    assert len(blocks) == 1
    assert blocks[0][0] == "SELECT ["
    assert blocks[0][1] == (
        'concat_str([col("first"), col("last")], '
        'separator=",").alias("name"), col("region")'
    )


def test_polars_plan_mappings_collects_projection_and_with_columns():
    plan = (
        'SELECT [col("total").alias("grand_total")]\n'
        'WITH_COLUMNS: [col("amount").alias("total")]\n'
        'DF ["amount"]'
    )

    assert column_lineage._polars_plan_mappings(plan) == {
        "grand_total": ["total"],
        "total": ["amount"],
    }



def test_polars_plan_mappings_collects_aggregate_and_group_key_lineage():
    plan = (
        'AGGREGATE[maintain_order: false] '
        '[col("amount").sum().alias("total")] '
        'BY [col("region")]\\n'
        'DF ["amount", "region"]'
    )

    assert column_lineage._polars_plan_mappings(plan) == {
        "total": ["amount"]
    }

def test_polars_source_columns_reads_in_memory_dataframe_schema():
    plan = 'DF ["amount", "region", "created_at"]'

    assert column_lineage._polars_source_columns(plan) == {
        "amount",
        "region",
        "created_at",
    }


def test_polars_expand_sources_resolves_intermediate_aliases():
    mappings = {
        "grand_total": ["total"],
        "total": ["amount", "tax"],
    }

    assert column_lineage._polars_expand_sources(
        "grand_total",
        mappings,
        {"amount", "tax"},
    ) == ["amount", "tax"]


def test_polars_expand_sources_stops_at_cycles():
    mappings = {
        "first": ["second"],
        "second": ["first"],
    }

    assert column_lineage._polars_expand_sources("first", mappings) == [
        "first"
    ]


def test_build_polars_column_lineage_resolves_aliases_without_collecting(
    fake_polars,
):
    plan = (
        'SELECT [col("total").alias("grand_total"), col("region")]\n'
        'WITH_COLUMNS: [col("amount").alias("total")]\n'
        'DF ["amount", "region"]'
    )
    lazy_frame = FakeLazyFrame(
        plan,
        columns=["grand_total", "region"],
    )

    assert column_lineage.build_polars_column_lineage(lazy_frame) == {
        "grand_total": ["amount"],
        "region": ["region"],
    }


def test_build_polars_column_lineage_omits_literal_output(fake_polars):
    plan = (
        'SELECT [col("amount"), lit(1).alias("constant")]\n'
        'DF ["amount"]'
    )
    lazy_frame = FakeLazyFrame(
        plan,
        columns=["amount", "constant"],
    )

    assert column_lineage.build_polars_column_lineage(lazy_frame) == {
        "amount": ["amount"]
    }


def test_build_polars_column_lineage_returns_empty_for_empty_plan(fake_polars):
    lazy_frame = FakeLazyFrame("", columns=[])

    assert column_lineage.build_polars_column_lineage(lazy_frame) == {}


def test_build_polars_column_lineage_rejects_non_lazyframe(fake_polars):
    with pytest.raises(
        TypeError,
        match="expects a polars.LazyFrame",
    ):
        column_lineage.build_polars_column_lineage(object())


def test_build_polars_column_lineage_does_not_fabricate_dataset_names(
    fake_polars,
):
    plan = 'SELECT [col("derived")]\nDF ["source"]'
    lazy_frame = FakeLazyFrame(plan, columns=["derived"])

    assert column_lineage.build_polars_column_lineage(lazy_frame) == {
        "derived": ["derived"]
    }
