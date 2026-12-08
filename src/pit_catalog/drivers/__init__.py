"""Generic declarative ingestion drivers for public point-in-time datasets."""

from pit_catalog.drivers.ckan_datastore import fetch_ckan_datastore, resolve_ckan_resource_meta
from pit_catalog.drivers.common import RawDriverBatch
from pit_catalog.drivers.contract import DeclarativeDatasetContract
from pit_catalog.drivers.engine import (
    check_declarative_change_gate,
    make_declarative_fetcher,
    transform_raw_batch,
)
from pit_catalog.drivers.http_csv import fetch_http_csv
from pit_catalog.drivers.http_json_records import fetch_http_json_records
from pit_catalog.drivers.paginated_json_api import fetch_paginated_json_api
from pit_catalog.drivers.spec import (
    ArrowColType,
    CadenceType,
    DeclarativeColumnSpec,
    DeclarativeDatasetSpec,
    DriverType,
    PaginationSpec,
    SnapshotMode,
    SubSourceSpec,
    default_registry_dir,
    export_spec_json_schema,
    load_declarative_spec_file,
    load_declarative_specs,
)
from pit_catalog.drivers.xml_records import fetch_xml_records
from pit_catalog.drivers.zip_member_csv import fetch_zip_member_csv
from pit_catalog.drivers.zip_member_json import fetch_zip_member_json

__all__ = [
    "ArrowColType",
    "CadenceType",
    "DeclarativeColumnSpec",
    "DeclarativeDatasetContract",
    "DeclarativeDatasetSpec",
    "DriverType",
    "PaginationSpec",
    "RawDriverBatch",
    "SnapshotMode",
    "SubSourceSpec",
    "check_declarative_change_gate",
    "default_registry_dir",
    "export_spec_json_schema",
    "fetch_ckan_datastore",
    "fetch_http_csv",
    "fetch_http_json_records",
    "fetch_paginated_json_api",
    "fetch_xml_records",
    "fetch_zip_member_csv",
    "fetch_zip_member_json",
    "load_declarative_spec_file",
    "load_declarative_specs",
    "make_declarative_fetcher",
    "resolve_ckan_resource_meta",
    "transform_raw_batch",
]
