"""Best-effort column lineage extraction for SQL, Spark DataFrames, and Polars LazyFrames.

SQL lineage is derived from SQLGlot query analysis. Spark lineage is derived from the
analyzed Catalyst logical-plan tree and expression IDs where the installed Spark
version exposes the relevant JVM methods. Polars lineage is derived from the textual
unoptimized logical plan. Polars source dataset identities are not available for
every LazyFrame (especially in-memory DataFrames), so that extractor returns column
names rather than inventing dataset names.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Iterable


def _unique(values: Iterable[str]) -> list[str]:
    result: list[str] = []
    for value in values:
        if value and value not in result:
            result.append(value)
    return result


def _scala_items(scala_seq: Any) -> list[Any]:
    """Convert a Scala collection exposed by Py4J to a Python list."""
    try:
        iterator = scala_seq.iterator()
        values = []
        while iterator.hasNext():
            values.append(iterator.next())
        return values
    except Exception:
        try:
            return list(scala_seq)
        except Exception:
            return []


def _call(obj: Any, method: str, default: Any = None) -> Any:
    try:
        return getattr(obj, method)()
    except Exception:
        return default


def _expr_id(attribute: Any) -> str | None:
    try:
        return str(attribute.exprId().id())
    except Exception:
        return None


def _attribute_name(attribute: Any) -> str | None:
    name = _call(attribute, "name")
    return str(name) if name is not None else None


def _attribute_qualifier(attribute: Any) -> str | None:
    qualifier = _call(attribute, "qualifier")
    parts = _scala_items(qualifier) if qualifier is not None else []
    clean = [str(part).strip("`'") for part in parts if str(part)]
    return ".".join(clean) if clean else None


def _expression_references(expression: Any) -> list[Any]:
    references = _call(expression, "references")
    return _scala_items(references) if references is not None else []


def _expression_children(expression: Any) -> list[Any]:
    children = _call(expression, "children")
    return _scala_items(children) if children is not None else []


def _named_expression_id(expression: Any) -> str | None:
    return _expr_id(expression)


def _node_name(node: Any) -> str:
    value = _call(node, "nodeName")
    return str(value) if value is not None else type(node).__name__


def _node_children(node: Any) -> list[Any]:
    children = _call(node, "children")
    return _scala_items(children) if children is not None else []


def _node_output(node: Any) -> list[Any]:
    output = _call(node, "output")
    return _scala_items(output) if output is not None else []


def _node_expressions(node: Any) -> list[Any]:
    expressions = _call(node, "expressions")
    return _scala_items(expressions) if expressions is not None else []


def _walk_expression(expression: Any) -> list[Any]:
    """Return an expression and its descendants, without assuming a Spark class."""
    result = []
    stack = [expression]
    seen = set()
    while stack:
        current = stack.pop()
        marker = id(current)
        if marker in seen:
            continue
        seen.add(marker)
        result.append(current)
        stack.extend(reversed(_expression_children(current)))
    return result


def _spark_expression_sources(expression: Any, child_lineage: dict[str, list[str]]) -> list[str]:
    sources: list[str] = []
    for reference in _expression_references(expression):
        expr_id = _expr_id(reference)
        if expr_id and expr_id in child_lineage:
            sources.extend(child_lineage[expr_id])
        else:
            name = _attribute_name(reference)
            qualifier = _attribute_qualifier(reference)
            if name:
                sources.append(f"{qualifier}.{name}" if qualifier else name)
    return _unique(sources)


def _spark_leaf_source(node: Any, attribute: Any) -> str:
    """Identify a leaf attribute without parsing the textual logical plan."""
    name = _attribute_name(attribute) or str(attribute)
    qualifier = _attribute_qualifier(attribute)
    return f"{qualifier}.{name}" if qualifier else name


def _spark_tree_lineage(node: Any, visited: set[int] | None = None) -> dict[str, list[str]]:
    """Return exprId -> original source columns for a Catalyst logical-plan node."""
    if visited is None:
        visited = set()
    marker = id(node)
    if marker in visited:
        return {}
    visited.add(marker)

    children = _node_children(node)
    child_maps = [_spark_tree_lineage(child, visited.copy()) for child in children]
    child_lineage: dict[str, list[str]] = {}
    for mapping in child_maps:
        for expr_id, sources in mapping.items():
            child_lineage.setdefault(expr_id, [])
            child_lineage[expr_id] = _unique(child_lineage[expr_id] + sources)

    outputs = _node_output(node)
    if not outputs:
        return child_lineage

    expressions = _node_expressions(node)
    expressions_by_id: dict[str, Any] = {}
    for expression in expressions:
        for candidate in _walk_expression(expression):
            expr_id = _named_expression_id(candidate)
            if expr_id:
                expressions_by_id[expr_id] = candidate

    node_type = _node_name(node).lower()
    result: dict[str, list[str]] = {}

    for output in outputs:
        output_id = _expr_id(output)
        output_name = _attribute_name(output)
        if not output_id:
            continue

        # Project/Aggregate outputs are generally aliases or named expressions.
        expression = expressions_by_id.get(output_id)
        if expression is not None:
            sources = _spark_expression_sources(expression, child_lineage)
            if sources:
                result[output_id] = sources
            # A named expression with no references (for example lit(1).alias(...))
            # has no source-column lineage. Do not manufacture self-lineage.
            continue

        # Pass-through nodes (Filter, Sort, Join, SubqueryAlias, Repartition, ...)
        # preserve expression IDs in most Spark versions.
        if output_id in child_lineage:
            sources = list(child_lineage[output_id])
            if "subqueryalias" in node_type:
                qualifier = _attribute_qualifier(output)
                if qualifier:
                    sources = [
                        source if "." in source else f"{qualifier}.{source}"
                        for source in sources
                    ]
            result[output_id] = _unique(sources)
            continue

        # Some operators recreate attributes with new expression IDs. Resolve only
        # an unambiguous name match across their child outputs.
        matches: list[str] = []
        for child in children:
            for child_output in _node_output(child):
                if _attribute_name(child_output) != output_name:
                    continue
                child_id = _expr_id(child_output)
                if child_id and child_id in child_lineage:
                    matches.extend(child_lineage[child_id])
        matches = _unique(matches)
        if matches:
            result[output_id] = matches
            continue

        # Leaf nodes represent the original source attributes.
        if not children:
            result[output_id] = [_spark_leaf_source(node, output)]
            continue

        # If an output cannot be traced structurally, omit it rather than inventing
        # a source column from the output's own name.

    return result


def _spark_public_lineage(df) -> dict[str, list[str]]:
    plan = df._jdf.queryExecution().analyzed()
    expr_lineage = _spark_tree_lineage(plan)
    public: dict[str, list[str]] = {}

    for attribute in _node_output(plan):
        expr_id = _expr_id(attribute)
        name = _attribute_name(attribute)
        if not name or not expr_id:
            continue
        sources = expr_lineage.get(expr_id, [])
        if sources:
            public[name] = _unique(sources)

    return public



def build_spark_column_lineage(df) -> dict[str, list[str]]:
    """Build output-column -> original source-column lineage from Catalyst.

    This extractor deliberately does not parse Spark's textual logical plan or
    invent a fallback mapping when structural traversal cannot resolve a column.
    """
    try:
        return _spark_public_lineage(df)
    except Exception as exc:
        raise RuntimeError(
            "Unable to extract Spark column lineage from the analyzed Catalyst "
            f"logical plan: {exc}"
        ) from exc




# ---------------------------------------------------------------------------
# Generic SQL column lineage
# ---------------------------------------------------------------------------


def build_sql_column_lineage(
    sql: str,
    schema: dict[str, Any] | None = None,
    dialect: str | None = None,
) -> dict[str, list[str]]:
    """Build output-column -> original source-column lineage from a SQL query.

    SQLGlot is used to parse and analyze the query. The optional schema helps
    resolve unqualified columns and expand wildcard projections. Without schema
    information, SQLGlot can still resolve many queries, including queries with
    a single source table, aliases, joins with qualified columns, CTEs and
    subqueries.

    Source columns are returned as ``table.column`` names. Catalog and schema
    qualifiers are preserved when present. Unresolved lineage leaves are omitted
    rather than being represented as fabricated source columns.

    Args:
        sql: A single SQL query that produces a result set.
        schema: Optional SQLGlot schema mapping, for example
            ``{"customers": {"customer_id": "INT", "name": "TEXT"}}``.
        dialect: Optional SQL dialect understood by SQLGlot, such as ``"postgres"``.

    Returns:
        A mapping from each named output column to its original source columns.

    Raises:
        TypeError: If ``sql`` is not a string.
        ValueError: If ``sql`` is empty or SQLGlot cannot analyze the query.
        RuntimeError: If SQLGlot is not installed.
    """
    if not isinstance(sql, str):
        raise TypeError("build_sql_column_lineage() expects a SQL string.")

    if not sql.strip():
        raise ValueError("SQL query must not be empty.")

    try:
        import sqlglot
        from sqlglot import exp
        from sqlglot.lineage import lineage as sqlglot_lineage
    except ImportError as exc:
        raise RuntimeError(
            "SQLGlot is required to build SQL column lineage. "
            "Install the 'sqlglot' package."
        ) from exc

    try:
        parsed_query = sqlglot.parse_one(sql, read=dialect)
        projections = parsed_query.selects
        if not projections:
            raise ValueError("SQL query does not expose output-column projections.")

        result: dict[str, list[str]] = {}

        # SQLGlot versions differ in whether lineage(column=None) is supported.
        # Resolving each named projection explicitly works across those versions.
        for projection in projections:
            output_column = projection.alias_or_name
            if not output_column:
                raise ValueError(
                    "Unable to determine an output-column name for projection: "
                    f"{projection.sql(dialect=dialect)}"
                )

            root = sqlglot_lineage(
                column=output_column,
                sql=sql,
                schema=schema or {},
                dialect=dialect,
            )
            source_columns: list[str] = []

            for node in root.walk():
                if node.downstream:
                    continue

                # SQLGlot represents resolved physical-table leaves with a Table
                # expression. Placeholder leaves indicate unresolved sources and
                # are deliberately ignored.
                if not isinstance(node.expression, exp.Table):
                    continue

                column_name = node.name.rsplit(".", 1)[-1].strip()
                if not column_name or column_name == "*":
                    continue

                table_parts = [
                    part
                    for part in (
                        node.expression.catalog,
                        node.expression.db,
                        node.expression.name,
                    )
                    if part
                ]
                if not table_parts:
                    continue

                source_columns.append(".".join([*table_parts, column_name]))

            resolved_sources = _unique(source_columns)
            if resolved_sources:
                result[output_column] = resolved_sources

    except Exception as exc:
        raise ValueError(f"Unable to extract SQL column lineage: {exc}") from exc

    return result

# ---------------------------------------------------------------------------
# Polars column lineage
# ---------------------------------------------------------------------------

_POLARS_COLUMN_RE = re.compile(
    r"\bcol\(\s*(?:\"([^\"]+)\"|'([^']+)')\s*\)"
)
_POLARS_ALIAS_RE = re.compile(
    r"\.alias\(\s*(?:\"([^\"]+)\"|'([^']+)')\s*\)"
)


def _polars_extract_columns(expression: str) -> list[str]:
    return _unique([(m.group(1) or m.group(2)) for m in _POLARS_COLUMN_RE.finditer(expression)])


def _polars_output_name(expression: str) -> str | None:
    aliases = list(_POLARS_ALIAS_RE.finditer(expression))
    if aliases:
        return aliases[-1].group(1) or aliases[-1].group(2)
    match = re.fullmatch(
        r"\s*col\(\s*(?:\"([^\"]+)\"|'([^']+)')\s*\)\s*",
        expression,
    )
    return (match.group(1) or match.group(2)) if match else None


def _polars_get_plan(lf) -> str:
    try:
        return lf.explain(format="plain", optimized=False)
    except TypeError:
        return lf.explain(optimized=False)


def _polars_output_columns(lf) -> list[str]:
    try:
        return list(lf.collect_schema().names())
    except AttributeError:
        return list(lf.schema.keys())


def _split_top_level(text: str) -> list[str]:
    """Split comma-separated expressions without splitting nested calls or strings."""
    result: list[str] = []
    current: list[str] = []
    depth = 0
    quote: str | None = None
    escaped = False

    for char in text:
        if escaped:
            current.append(char)
            escaped = False
            continue
        if char == "\\" and quote:
            current.append(char)
            escaped = True
            continue
        if quote:
            current.append(char)
            if char == quote:
                quote = None
            continue
        if char in ("'", '"'):
            quote = char
            current.append(char)
            continue
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth = max(0, depth - 1)

        if char == "," and depth == 0:
            value = "".join(current).strip()
            if value:
                result.append(value)
            current = []
        else:
            current.append(char)

    value = "".join(current).strip()
    if value:
        result.append(value)
    return result


def _polars_extract_bracket_blocks(plan: str, keyword_pattern: str) -> list[tuple[str, str]]:
    """Extract expression blocks after a plan keyword, balancing nested brackets."""
    results: list[tuple[str, str]] = []
    pattern = re.compile(keyword_pattern, re.MULTILINE)
    for match in pattern.finditer(plan):
        start = plan.find("[", match.start())
        if start < 0:
            continue
        depth, quote, escaped = 0, None, False
        end = None
        for index in range(start, len(plan)):
            char = plan[index]
            if escaped:
                escaped = False
                continue
            if char == "\\":
                escaped = True
                continue
            if quote:
                if char == quote:
                    quote = None
                continue
            if char in ("'", '"'):
                quote = char
                continue
            if char == "[":
                depth += 1
            elif char == "]":
                depth -= 1
                if depth == 0:
                    end = index
                    break
        if end is not None:
            results.append((match.group(0).strip(), plan[start + 1:end]))
    return results


def _polars_plan_mappings(plan: str) -> dict[str, list[str]]:
    """Collect alias/aggregate mappings from all operations in a Polars plan."""
    mappings: dict[str, list[str]] = defaultdict(list)

    # SELECT blocks are ordered root-to-leaf in Polars' textual plan.
    select_blocks = _polars_extract_bracket_blocks(plan, r"\bSELECT\s*\[")
    for _, block in select_blocks:
        for expression in _split_top_level(block):
            target = _polars_output_name(expression)
            sources = _polars_extract_columns(expression)
            if target and sources and not (len(sources) == 1 and sources[0] == target):
                mappings[target] = _unique(mappings[target] + sources)

    # WITH_COLUMNS expressions create or replace columns.
    with_columns_blocks = _polars_extract_bracket_blocks(plan, r"\bWITH_COLUMNS\s*:\s*\[")
    for _, block in with_columns_blocks:
        for expression in _split_top_level(block):
            target = _polars_output_name(expression)
            sources = _polars_extract_columns(expression)
            if target and sources and not (len(sources) == 1 and sources[0] == target):
                mappings[target] = _unique(mappings[target] + sources)

    # Aggregate expressions and group keys are represented separately.
    for match in re.finditer(r"\bAGGREGATE(?:\[[^\]]*\])?\s*\[", plan):
        # match.end() points just after the opening bracket of the expression list;
        # an optional [maintain_order: ...] metadata block may precede it.
        block_start = match.end() - 1
        depth, quote, escaped, block_end = 0, None, False, None
        for index in range(block_start, len(plan)):
            char = plan[index]
            if escaped:
                escaped = False
                continue
            if char == "\\":
                escaped = True
                continue
            if quote:
                if char == quote:
                    quote = None
                continue
            if char in ("'", '"'):
                quote = char
                continue
            if char == "[":
                depth += 1
            elif char == "]":
                depth -= 1
                if depth == 0:
                    block_end = index
                    break
        if block_end is None:
            continue
        block = plan[block_start + 1:block_end]
        for expression in _split_top_level(block):
            target = _polars_output_name(expression)
            sources = _polars_extract_columns(expression)
            if target and sources and not (len(sources) == 1 and sources[0] == target):
                mappings[target] = _unique(mappings[target] + sources)

        by_match = re.search(r"\bBY\s*\[(.*?)\]", plan[block_end:], re.DOTALL)
        if by_match:
            for expression in _split_top_level(by_match.group(1)):
                sources = _polars_extract_columns(expression)
                target = _polars_output_name(expression)
                if not target and len(sources) == 1:
                    target = sources[0]
                if target and sources and not (len(sources) == 1 and sources[0] == target):
                    mappings[target] = _unique(mappings[target] + sources)

    return dict(mappings)


def _polars_source_columns(plan: str) -> set[str]:
    """Extract source schema names from in-memory DF nodes when exposed in the plan."""
    columns: set[str] = set()
    for match in re.finditer(r"\bDF\s*\[([^\]]*)\]", plan):
        columns.update(re.findall(r'["\']([^"\']+)["\']', match.group(1)))
    return columns


def _polars_expand_sources(
    column: str,
    mappings: dict[str, list[str]],
    source_columns: set[str] | None = None,
) -> list[str]:
    """Resolve intermediate aliases to upstream column names, stopping at source schemas."""
    source_columns = source_columns or set()
    terminal: list[str] = []
    stack: list[tuple[str, frozenset[str]]] = [(column, frozenset())]
    while stack:
        current, path = stack.pop()
        if current in source_columns:
            terminal.append(current)
            continue
        if current in path:
            terminal.append(current)
            continue
        sources = [s for s in mappings.get(current, []) if s != current]
        if not sources:
            terminal.append(current)
            continue
        next_path = path | {current}
        for source in reversed(sources):
            stack.append((source, next_path))
    return _unique(terminal)


def build_polars_column_lineage(lf):
    """Build output-column -> upstream column-name lineage from a Polars LazyFrame.

    This inspects the unoptimized logical plan and does not collect the LazyFrame.
    Dataset names are intentionally not fabricated when the plan does not expose them.
    """
    try:
        import polars as pl
    except ImportError as exc:
        raise RuntimeError("Polars is required to build column lineage.") from exc

    if not isinstance(lf, pl.LazyFrame):
        raise TypeError("build_polars_column_lineage() expects a polars.LazyFrame.")

    plan = _polars_get_plan(lf)
    if not plan:
        return {}

    output_columns = _polars_output_columns(lf)
    mappings = _polars_plan_mappings(plan)
    source_columns = _polars_source_columns(plan)

    # The final projection determines which outputs we return. If a column is
    # passed through unchanged, its name is its direct dependency.
    projection_blocks = _polars_extract_bracket_blocks(plan, r"\bSELECT\s*\[")
    final_expressions = _split_top_level(projection_blocks[0][1]) if projection_blocks else []
    direct: dict[str, list[str]] = {}
    for expression in final_expressions:
        target = _polars_output_name(expression)
        sources = _polars_extract_columns(expression)
        if target and sources:
            direct[target] = sources
        elif len(sources := _polars_extract_columns(expression)) == 1:
            direct[sources[0]] = sources

    result: dict[str, list[str]] = {}
    for output in output_columns:
        sources = direct.get(output)
        if not sources:
            sources = mappings.get(output, [])
        if not sources and output in source_columns:
            sources = [output]
        if not sources:
            # Literal expressions and unresolved outputs have no known source column.
            continue

        expanded: list[str] = []
        for source in sources:
            expanded.extend(_polars_expand_sources(source, mappings, source_columns))
        resolved = _unique(expanded or sources)
        if resolved:
            result[output] = resolved

    return result