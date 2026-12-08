"""Strict Pydantic v2 schema and YAML loader for declarative PIT dataset specs."""

from __future__ import annotations

import ast
import json
import math
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Literal, cast

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

DriverType = Literal[
    "http_csv",
    "http_json_records",
    "zip_member_csv",
    "zip_member_json",
    "xml_records",
    "ckan_datastore",
    "paginated_json_api",
    "legacy_python",
]

ArrowColType = Literal[
    "string",
    "int32",
    "int64",
    "float32",
    "float64",
    "bool",
    "date32",
    "timestamp_utc_ms",
]

CadenceType = Literal["hourly", "daily", "weekly", "monthly"]
SnapshotMode = Literal["full_snapshot_diff", "append_only"]

_DATASET_ID_RE = re.compile(r"^[a-z0-9_]+$")
_COLUMN_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RESERVED_ENVELOPE_COLS: frozenset[str] = frozenset(
    {
        "event_period_end_utc",
        "known_time_utc",
        "initial_known_time_utc",
        "prior_known_time_utc",
        "revision_seq",
        "record_op",
        "vintage_source",
        "payload_sha256",
        "raw_payload_json",
        "entity_id",
        "match_status",
        "pit_primary_lei",
        "pit_primary_figi",
        "pit_primary_cik",
        "pit_primary_ticker",
        "pit_primary_ownership_share",
        "entity_mapping_known_time_utc",
        "event_year",
        "event_quarter",
        "pub_date",
    }
)


def default_registry_dir() -> Path:
    """Return canonical repository registry directory (<repo>/registry)."""
    return Path(__file__).resolve().parents[3] / "registry"


def _eval_filter_ast(node: ast.AST, row: Mapping[str, object]) -> object:
    if isinstance(node, ast.Expression):
        return _eval_filter_ast(node.body, row)
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id == "None":
            return None
        if node.id == "True":
            return True
        if node.id == "False":
            return False
        raw = row.get(node.id)
        return raw.strip() if isinstance(raw, str) else raw
    if (
        isinstance(node, ast.Subscript)
        and isinstance(node.value, ast.Name)
        and node.value.id == "row"
        and isinstance(node.slice, ast.Constant)
        and isinstance(node.slice.value, str)
    ):
        raw = row.get(node.slice.value)
        return raw.strip() if isinstance(raw, str) else raw
    if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
        vals = [_eval_filter_ast(elt, row) for elt in node.elts]
        return tuple(vals)
    if isinstance(node, ast.UnaryOp):
        operand = _eval_filter_ast(node.operand, row)
        if isinstance(node.op, ast.Not):
            return not bool(operand)
        if isinstance(node.op, ast.USub) and isinstance(operand, (int, float)):
            return -operand
        raise ValueError(f"Unsupported unary operator in row_filter_expr: {type(node.op).__name__}")
    if isinstance(node, ast.BoolOp):
        if isinstance(node.op, ast.And):
            return all(bool(_eval_filter_ast(v, row)) for v in node.values)
        if isinstance(node.op, ast.Or):
            return any(bool(_eval_filter_ast(v, row)) for v in node.values)
        raise ValueError(f"Unsupported bool operator in row_filter_expr: {type(node.op).__name__}")
    if isinstance(node, ast.Compare):
        left = _eval_filter_ast(node.left, row)
        for op, comp_node in zip(node.ops, node.comparators, strict=True):
            right = _eval_filter_ast(comp_node, row)
            if isinstance(op, ast.Eq):
                ok = left == right
            elif isinstance(op, ast.NotEq):
                ok = left != right
            elif isinstance(op, ast.In):
                ok = left in right if isinstance(right, (tuple, str, list, set)) else False
            elif isinstance(op, ast.NotIn):
                ok = left not in right if isinstance(right, (tuple, str, list, set)) else False
            elif isinstance(op, ast.Is):
                ok = left is right
            elif isinstance(op, ast.IsNot):
                ok = left is not right
            elif isinstance(op, (ast.Lt, ast.LtE, ast.Gt, ast.GtE)):
                if left is None or right is None:
                    ok = False
                else:
                    left_num = _to_finite_float(left)
                    right_num = _to_finite_float(right)
                    lhs: float | str = (
                        left_num if left_num is not None and right_num is not None else str(left)
                    )
                    rhs: float | str = (
                        right_num if left_num is not None and right_num is not None else str(right)
                    )
                    if isinstance(op, ast.Lt):
                        ok = lhs < rhs  # type: ignore[operator]
                    elif isinstance(op, ast.LtE):
                        ok = lhs <= rhs  # type: ignore[operator]
                    elif isinstance(op, ast.Gt):
                        ok = lhs > rhs  # type: ignore[operator]
                    else:
                        ok = lhs >= rhs  # type: ignore[operator]
            else:
                raise ValueError(
                    f"Unsupported comparison operator in row_filter_expr: {type(op).__name__}"
                )
            if not ok:
                return False
            left = right
        return True
    raise ValueError(f"Disallowed AST node in row_filter_expr: {type(node).__name__}")


def _to_finite_float(val: object) -> float | None:
    if isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        fval = float(val)
        return fval if math.isfinite(fval) else None
    if isinstance(val, str):
        txt = val.strip()
        if not txt:
            return None
        try:
            fval = float(txt)
            return fval if math.isfinite(fval) else None
        except ValueError:
            return None
    return None


def validate_filter_expr(expr: str) -> ast.Expression:
    """Parse and validate a safe declarative row_filter_expr AST."""
    tree = ast.parse(expr, mode="eval")
    _eval_filter_ast(tree, {})
    return tree


def evaluate_filter_expr(expr: str | ast.Expression, row: Mapping[str, object]) -> bool:
    """Safely evaluate a validated row_filter_expr against a raw upstream record."""
    tree = validate_filter_expr(expr) if isinstance(expr, str) else expr
    return bool(_eval_filter_ast(tree, row))


class SubSourceSpec(BaseModel):
    """Named upstream feed source within a multi-endpoint declarative dataset."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(min_length=1)
    url: str = Field(min_length=1)
    http_method: Literal["GET", "POST"] | None = None
    http_json_body: dict[str, object] | None = None
    records_path: str | None = None
    records_dict_values: bool | None = None
    known_time_json_path: str | None = None
    min_rows: int = Field(default=1, ge=1)


class PaginationSpec(BaseModel):
    """Pagination parameters for paginated_json_api driver."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: Literal["offset_limit", "page_number", "cursor"] = "offset_limit"
    limit_param: str = "limit"
    offset_param: str = "offset"
    page_param: str = "page"
    cursor_param: str = "cursor"
    next_cursor_path: str | None = None
    page_size: int = Field(default=1000, ge=1, le=50_000)
    max_pages: int = Field(default=100, ge=1, le=10_000)
    allow_max_pages_stop: bool = False


class DeclarativeColumnSpec(BaseModel):
    """Typed column projection from raw upstream records to Silver Parquet schema."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    arrow_type: ArrowColType
    nullable: bool = True
    source: str | tuple[str, ...] | None = None
    exclude_from_hash: bool = False
    required_on_active: bool = False

    @model_validator(mode="after")
    def _validate_col(self) -> DeclarativeColumnSpec:
        if not _COLUMN_NAME_RE.match(self.name):
            raise ValueError(f"Invalid column name {self.name!r}")
        if self.name in _RESERVED_ENVELOPE_COLS:
            raise ValueError(f"Column {self.name!r} collides with shared envelope column")
        return self


class DeclarativeDatasetSpec(BaseModel):
    """Strict validated YAML specification for a declarative dataset."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    # Metadata
    dataset_id: str
    version: str = "1.0.0"
    title: str = Field(min_length=3)
    description: str = Field(min_length=10)
    short_label: str | None = None
    vertical: str = Field(min_length=2)
    region: str = Field(min_length=2)
    cadence: CadenceType
    license_spdx_or_name: str = Field(min_length=2)
    source_url: str = Field(min_length=1)
    sources: tuple[SubSourceSpec, ...] = ()
    overwrite_mechanic: str = Field(min_length=5)
    entity_join_keys: tuple[str, ...] = ()

    # Driver configuration
    driver: DriverType
    http_method: Literal["GET", "POST"] = "GET"
    http_json_body: dict[str, object] | None = None
    http_headers: dict[str, str] = Field(default_factory=dict)
    change_gated: bool = False
    encoding: str = "utf-8-sig"
    delimiter: str = Field(default=",", min_length=1, max_length=1)
    strip_header_whitespace: bool = True
    skip_rows: int = Field(default=0, ge=0, le=100)
    csv_headers: tuple[str, ...] = ()
    zip_member_pattern: str | None = None
    ckan_api_base: str | None = None
    ckan_package_id: str | None = None
    ckan_resource_id: str | None = None
    ckan_prefer_csv: bool = False
    records_path: str | None = None
    records_dict_values: bool = False
    explode_path: str | None = None
    pagination: PaginationSpec | None = None
    event_time_sources: tuple[str, ...] = ()
    known_time_json_path: str | None = None
    use_http_last_modified: bool = False
    entity_ticker_source: str | None = None
    resolve_sec_entities: bool = False
    entity_name_source: str | None = None
    entity_id_prefix: str = "ENT"
    d1_sync: bool = True
    cron_enabled: bool = True

    # Bitemporal & Hygiene rules
    natural_key_columns: tuple[str, ...] = Field(min_length=1)
    snapshot_mode: SnapshotMode
    drop_columns: tuple[str, ...] = ()
    drift_ignore_columns: tuple[str, ...] = ()
    row_filter_expr: str | None = None
    max_delete_pct: float = Field(default=0.25, gt=0.0, le=1.0)
    min_row_count: int = Field(default=1, ge=0)
    columns: tuple[DeclarativeColumnSpec, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_spec(self) -> DeclarativeDatasetSpec:
        if not _DATASET_ID_RE.match(self.dataset_id):
            raise ValueError(f"dataset_id must match ^[a-z0-9_]+$: {self.dataset_id!r}")
        if "\u2014" in self.title or "\u2014" in self.description:
            raise ValueError("title and description must not contain em-dash characters")
        if self.short_label and "\u2014" in self.short_label:
            raise ValueError("short_label must not contain em-dash characters")

        col_names = [c.name for c in self.columns]
        if len(set(col_names)) != len(col_names):
            raise ValueError(f"Duplicate column names in {self.dataset_id}")
        by_name = {c.name: c for c in self.columns}

        if len(set(self.natural_key_columns)) != len(self.natural_key_columns):
            raise ValueError(f"Duplicate natural_key_columns in {self.dataset_id}")
        for nk in self.natural_key_columns:
            col = by_name.get(nk)
            if col is None:
                raise ValueError(
                    f"Natural key column {nk!r} missing from columns in {self.dataset_id}"
                )
            if col.nullable:
                raise ValueError(
                    f"Natural key column {nk!r} must have nullable=false in {self.dataset_id}"
                )

        if self.driver == "ckan_datastore" and not (self.ckan_api_base and self.ckan_package_id):
            raise ValueError(
                "ckan_datastore driver requires ckan_api_base and ckan_package_id"
            )
        if self.driver == "paginated_json_api" and self.pagination is None:
            raise ValueError("paginated_json_api driver requires pagination config")
        if self.csv_headers and any(not h.strip() for h in self.csv_headers):
            raise ValueError("csv_headers must not contain blank column names")

        if self.row_filter_expr is not None:
            validate_filter_expr(self.row_filter_expr)
        if self.snapshot_mode == "full_snapshot_diff" and self.min_row_count < 1:
            raise ValueError(
                f"full_snapshot_diff dataset {self.dataset_id} requires min_row_count >= 1"
            )
        return self

    def natural_key_specs(self) -> tuple[DeclarativeColumnSpec, ...]:
        """Return DeclarativeColumnSpec entries ordered as natural_key_columns."""
        by_name = {c.name: c for c in self.columns}
        return tuple(by_name[nk] for nk in self.natural_key_columns)

    def payload_specs(self) -> tuple[DeclarativeColumnSpec, ...]:
        """Return non-key DeclarativeColumnSpec entries in declaration order."""
        nk_set = set(self.natural_key_columns)
        return tuple(c for c in self.columns if c.name not in nk_set)


def export_spec_json_schema(output_path: Path | None = None) -> dict[str, object]:
    """Generate and optionally write JSON Schema for DeclarativeDatasetSpec."""
    schema = DeclarativeDatasetSpec.model_json_schema()
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        serialized = json.dumps(schema, indent=2, sort_keys=True) + "\n"
        output_path.write_text(serialized, encoding="utf-8")
    return cast("dict[str, object]", schema)


def load_declarative_spec_file(path: Path) -> DeclarativeDatasetSpec:
    """Load and validate a single YAML dataset spec file."""
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, Mapping):
        raise ValueError(f"Declarative YAML spec must be a mapping: {path}")
    return DeclarativeDatasetSpec.model_validate(dict(loaded))


def load_declarative_specs(registry_dir: Path | None = None) -> dict[str, DeclarativeDatasetSpec]:
    """Load all YAML specs under registry/datasets/*.yaml sorted by dataset_id."""
    root = registry_dir if registry_dir is not None else default_registry_dir()
    ds_dir = root / "datasets"
    if not ds_dir.is_dir():
        return {}
    specs: dict[str, DeclarativeDatasetSpec] = {}
    for yaml_path in sorted(ds_dir.glob("*.yaml")):
        spec = load_declarative_spec_file(yaml_path)
        if spec.dataset_id in specs:
            raise ValueError(f"Duplicate declarative dataset_id {spec.dataset_id!r} in {yaml_path}")
        specs[spec.dataset_id] = spec
    return {k: specs[k] for k in sorted(specs)}
