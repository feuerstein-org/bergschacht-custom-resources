"""Run the handler against pyiceberg's in-memory SQL catalog, with only AWS stubbed."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.exceptions import TableAlreadyExistsError, ValidationError
from pyiceberg.types import IntegerType
from s3tables_schema_manager import handler as module
from s3tables_schema_manager.types import parse_iceberg_type

TABLE = "ns.events"
PHYSICAL_ID = "bucket-arn|ns|events"
SCHEMA: dict[str, Any] = {
    "columns": [
        {"name": "id", "type": "string", "required": True},
        {"name": "ts", "type": "timestamp"},
        {"name": "value", "type": "int"},
        {"name": "tags", "type": "list<string>"},
    ],
    "partitionSpec": [{"sourceColumn": "ts", "transform": "day"}],
    "sortOrder": [{"sourceColumn": "ts", "direction": "asc"}],
}


@pytest.fixture
def catalog(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Catalog:
    """Replace the S3 Tables catalog and control plane."""
    catalog = InMemoryCatalog("test", warehouse=tmp_path.as_uri())
    catalog.create_namespace("ns")
    monkeypatch.setenv("AWS_REGION", "eu-west-1")
    monkeypatch.setattr(module, "_get_catalog", Mock(return_value=catalog))
    monkeypatch.setattr(module, "_get_table_arn", Mock(return_value="table-arn"))
    # S3 Tables only supports purge, while the SQL catalog only supports drop.
    monkeypatch.setattr(catalog, "purge_table", catalog.drop_table)
    return catalog


def _invoke(request_type: str, schema: dict[str, Any], old_schema: dict[str, Any] | None = None) -> dict[str, Any]:
    properties = {
        "TableBucketArn": "bucket-arn",
        "Namespace": "ns",
        "TableName": "events",
        "Schema": json.dumps(schema),
    }
    event: dict[str, Any] = {"RequestType": request_type, "ResourceProperties": properties}
    if request_type != "Create":
        event["PhysicalResourceId"] = PHYSICAL_ID
    if old_schema is not None:
        event["OldResourceProperties"] = {**properties, "Schema": json.dumps(old_schema)}
    return module.handler(event, None)


def test_create(catalog: Catalog) -> None:
    """Create applies the partition spec and sort order, and returns the table's attributes."""
    assert _invoke("Create", SCHEMA) == {
        "PhysicalResourceId": PHYSICAL_ID,
        "Data": {"SchemaId": "0", "TableArn": "table-arn", "TableName": "events", "Namespace": "ns"},
    }
    table = catalog.load_table(TABLE)
    assert table.spec().fields[0].name == "ts_day"
    assert table.sort_order().fields[0].source_id == table.schema().find_field("ts").field_id


def test_failed_create_removes_only_its_own_table(catalog: Catalog, monkeypatch: pytest.MonkeyPatch) -> None:
    """A half-finished create is cleaned up, but a table that already existed is kept."""
    with monkeypatch.context() as patch:
        patch.setattr(module, "apply_sort_order", Mock(side_effect=RuntimeError("commit failed")))
        with pytest.raises(RuntimeError, match="commit failed"):
            _invoke("Create", SCHEMA)
    assert not catalog.table_exists(TABLE)
    _invoke("Create", SCHEMA)
    with pytest.raises(TableAlreadyExistsError):
        _invoke("Create", SCHEMA)
    assert catalog.table_exists(TABLE)


def test_long_errors_are_shortened(caplog: pytest.LogCaptureFixture) -> None:
    """Many invalid columns still give an error that fits in CloudFormation's 4 KB response."""
    columns = [{"name": f"column_{i}", "type": "nope"} for i in range(1000)]
    with pytest.raises(RuntimeError, match=r"(?s)Unsupported Iceberg type.*see the logs") as error:
        _invoke("Update", {"columns": columns})
    assert len(str(error.value)) < 2000
    assert "columns.999.type" in caplog.text


def test_update_evolves_schema(catalog: Catalog) -> None:
    """Columns are renamed, promoted, made optional and added, and the update can be repeated."""
    _invoke("Create", SCHEMA)
    value_id = catalog.load_table(TABLE).schema().find_field("value").field_id
    desired = {
        **SCHEMA,
        "columns": [
            {"name": "id", "type": "string"},
            {"name": "ts", "type": "timestamp"},
            {"name": "renamed", "renamedFrom": "value", "type": "long", "doc": "Promoted value"},
            {"name": "tags", "type": "list<string>"},
            {"name": "extra", "type": "string"},
        ],
        "sortOrder": [{"sourceColumn": "renamed", "direction": "desc"}],
    }
    for _ in range(2):
        assert _invoke("Update", desired)["PhysicalResourceId"] == PHYSICAL_ID
        schema = catalog.load_table(TABLE).schema()
        assert [f.name for f in schema.fields] == ["id", "ts", "renamed", "tags", "extra"]
        assert schema.find_field("renamed").field_id == value_id
        assert str(schema.find_field("renamed").field_type) == "long"
        assert not schema.find_field("id").required


LEVELS = "list<struct<px:decimal(18,8),sz:decimal(18,8),n:int>>"


def _nested_ids(catalog: Catalog) -> list[int]:
    """Return the ids of all fields, including nested ones. Fails on duplicate ids."""
    schema = catalog.load_table(TABLE).schema()
    ids = [schema.find_field(name).field_id for name in schema.column_names]
    assert len(ids) == len(set(ids))
    return ids


def test_struct_column(catalog: Catalog) -> None:
    """A struct column is created, left alone when unchanged, and keeps its ids when the doc changes."""
    # `id` comes first so that the nested ids differ from the parser's placeholders
    columns = [{"name": "id", "type": "string"}, {"name": "bids", "type": LEVELS}]
    _invoke("Create", {"columns": columns})
    created = catalog.load_table(TABLE)
    ids = _nested_ids(catalog)
    assert len(ids) == 6  # id, bids, element, px, sz, n
    # No required fields
    assert not created.schema().find_field("bids.px").required

    _invoke("Update", {"columns": columns})
    assert catalog.load_table(TABLE).metadata_location == created.metadata_location

    _invoke("Update", {"columns": [columns[0], {**columns[1], "doc": "Best first"}]})
    assert catalog.load_table(TABLE).schema().find_field("bids").doc == "Best first"
    assert _nested_ids(catalog) == ids

    with catalog.load_table(TABLE).update_schema() as update:
        update.update_column(("bids", "element", "px"), doc="Price")  # added outside CDK
    _invoke("Update", {"columns": columns})
    assert catalog.load_table(TABLE).schema().find_field("bids.element.px").doc == "Price"


@pytest.mark.parametrize(
    ("old", "new", "changed", "deleted"),
    [
        ("struct<a:int,b:int>", "struct<c:string,a:long>", {"col.a": "long", "col.c": "string"}, "col.b"),
        (
            "list<struct<px:decimal(10,2),n:int>>",
            "list<struct<px:decimal(12,2),v:struct<x:int>>>",
            {"col.element.px": "decimal(12, 2)", "col.element.v.x": "int"},
            "col.element.n",
        ),
        (
            "map<struct<k:int>,struct<a:int,b:int>>",
            "map<struct<k:int>,struct<a:long>>",
            {"col.value.a": "long"},
            "col.value.b",
        ),
        ("list<int>", "list<long>", {"col.element": "long"}, None),
    ],
)
def test_update_evolves_nested_fields(
    catalog: Catalog, old: str, new: str, changed: dict[str, str], deleted: str | None
) -> None:
    """Nested fields are added, promoted and deleted, and the remaining ones keep their ids and with it the data."""
    _invoke("Create", {"columns": [{"name": "col", "type": old}]})
    before = catalog.load_table(TABLE).schema()
    _invoke("Update", {"columns": [{"name": "col", "type": new}]})
    table = catalog.load_table(TABLE)
    schema = table.schema()

    _nested_ids(catalog)  # No duplicate ids
    assert {name: str(schema.find_field(name).field_type) for name in changed} == changed
    assert set(before.column_names) - set(schema.column_names) == ({deleted} if deleted else set())
    for name in set(before.column_names) & set(schema.column_names):
        assert schema.find_field(name).field_id == before.find_field(name).field_id

    _invoke("Update", {"columns": [{"name": "col", "type": new}]})
    assert catalog.load_table(TABLE).metadata_location == table.metadata_location


@pytest.mark.parametrize(
    ("old", "new", "error"),
    [
        ("struct<a:long>", "struct<a:int>", r"Cannot change column type: col\.a"),
        ("list<struct<a:int>>", "list<struct<a:list<int>>>", r"Cannot change 'col\.element\.a'"),
        ("map<int,int>", "map<long,int>", "Cannot change 'col'"),
    ],
)
def test_update_rejects_invalid_nested_changes(catalog: Catalog, old: str, new: str, error: str) -> None:
    """Changes that Iceberg does not allow fail and leave the table unchanged."""
    _invoke("Create", {"columns": [{"name": "col", "type": old}]})
    location = catalog.load_table(TABLE).metadata_location
    with pytest.raises((ValueError, ValidationError), match=error):
        _invoke("Update", {"columns": [{"name": "col", "type": new}, {"name": "extra", "type": "int"}]})
    assert catalog.load_table(TABLE).metadata_location == location


def test_add_struct_column(catalog: Catalog) -> None:
    """Struct columns added later get their own ids, and the update can be repeated."""
    _invoke("Create", SCHEMA)
    added = [{"name": "bids", "type": LEVELS}, {"name": "asks", "type": LEVELS}]
    desired = {**SCHEMA, "columns": [*SCHEMA["columns"], *added]}
    _invoke("Update", desired)
    location = catalog.load_table(TABLE).metadata_location
    assert len(_nested_ids(catalog)) == 15  # 5 from SCHEMA, 5 per added column
    _invoke("Update", desired)
    assert catalog.load_table(TABLE).metadata_location == location


@pytest.mark.parametrize(
    ("type_str", "expected"),
    [
        ("map<decimal(18,8),string>", "map<decimal(18, 8), string>"),
        (
            "Map<string, struct<Px: decimal(18,8), tags: list<string>>>",
            "map<string, struct<1: Px: optional decimal(18, 8), 2: tags: optional list<string>>>",
        ),
        (
            "struct<\n  a:struct<\n    b:map<int,\n fixed(4)>\n  >,\n  c:int\n>",
            "struct<1: a: optional struct<1: b: optional map<int, fixed[4]>>, 2: c: optional int>",
        ),
    ],
)
def test_parse_nested_types(type_str: str, expected: str) -> None:
    """Commas split only at the top level, and struct field names keep their case."""
    assert str(parse_iceberg_type(type_str)) == expected


@pytest.mark.parametrize(
    "type_str",
    [
        "struct<>",
        "struct<int>",
        "struct<a:int,>",
        "struct<a:decimal(1,0)>>",
        "struct<a:nope>",
        "map<int>",
    ],
)
def test_parse_rejects_malformed_types(type_str: str) -> None:
    """Malformed nested types fail instead of being partly parsed."""
    with pytest.raises(ValueError, match=r"Unsupported Iceberg type|Expected"):
        parse_iceberg_type(type_str)


def test_update_removes_partition_and_sort_references(catalog: Catalog) -> None:
    """Deleting a referenced column clears its partition and sort fields first."""
    _invoke("Create", SCHEMA)
    _invoke("Update", {"columns": [{"name": "id", "type": "string"}]})
    table = catalog.load_table(TABLE)
    assert [f.name for f in table.schema().fields] == ["id"]
    assert not table.sort_order().fields


def test_rollback_reverts_rename(catalog: Catalog) -> None:
    """Rolling back a rename keeps the column's field id, and with it the data."""
    renamed = {
        **SCHEMA,
        "columns": [
            {"name": "event_time", "type": "timestamp", "renamedFrom": "ts"} if col["name"] == "ts" else col
            for col in SCHEMA["columns"]
        ],
        "partitionSpec": [{"sourceColumn": "event_time", "transform": "day"}],
        "sortOrder": [{"sourceColumn": "event_time", "direction": "asc"}],
    }
    _invoke("Create", SCHEMA)
    field_id = catalog.load_table(TABLE).schema().find_field("ts").field_id

    _invoke("Update", renamed, SCHEMA)
    table = catalog.load_table(TABLE)
    assert table.schema().find_field("event_time").field_id == field_id
    assert [f.name for f in table.spec().fields] == ["event_time_day"]

    _invoke("Update", SCHEMA, renamed)
    table = catalog.load_table(TABLE)
    assert table.schema().find_field("ts").field_id == field_id
    assert "event_time" not in table.schema().column_names
    assert table.sort_order().fields[0].source_id == field_id
    assert [f.name for f in table.spec().fields] == ["ts_day"]


def test_rollback_from_invalid_definition(catalog: Catalog) -> None:
    """A definition that failed validation does not block the rollback."""
    _invoke("Create", SCHEMA)
    invalid = {"columns": [{"name": "id", "type": "strng"}]}
    with pytest.raises(ValueError, match="Unsupported Iceberg type"):
        _invoke("Update", invalid, SCHEMA)
    _invoke("Update", SCHEMA, invalid)
    assert len(catalog.load_table(TABLE).schema().fields) == len(SCHEMA["columns"])


def test_second_rename_can_reuse_the_first_name(catalog: Catalog) -> None:
    """Renaming a column onwards wins over undoing its previous rename."""
    first = {"columns": [{"name": "b", "type": "int", "renamedFrom": "a"}]}
    second = {"columns": [{"name": "a", "type": "int"}, {"name": "c", "type": "int", "renamedFrom": "b"}]}
    _invoke("Create", {"columns": [{"name": "a", "type": "int"}]})
    field_id = catalog.load_table(TABLE).schema().find_field("a").field_id
    _invoke("Update", first)
    _invoke("Update", second, first)
    schema = catalog.load_table(TABLE).schema()
    assert schema.find_field("c").field_id == field_id
    assert schema.find_field("a").field_id != field_id

    _invoke("Update", first, second)
    schema = catalog.load_table(TABLE).schema()
    assert schema.column_names == ["b"]
    assert schema.find_field("b").field_id == field_id


def test_rollback_of_failed_rename(catalog: Catalog) -> None:
    """A rename that failed because its target exists does not block the rollback."""
    original = {"columns": [{"name": "a", "type": "int"}]}
    renamed = {"columns": [{"name": "b", "type": "int", "renamedFrom": "a"}]}
    _invoke("Create", original)
    field_id = catalog.load_table(TABLE).schema().find_field("a").field_id
    with catalog.load_table(TABLE).update_schema() as update:
        update.add_column("b", IntegerType())  # added outside CDK
    with pytest.raises(ValueError, match="Cannot rename 'a' -> 'b'"):
        _invoke("Update", renamed, original)
    _invoke("Update", original, renamed)
    assert catalog.load_table(TABLE).schema().find_field("a").field_id == field_id


def test_duplicate_partition_field_is_rejected(catalog: Catalog) -> None:
    """A second field with the same column and transform is not mistaken for a rename."""
    _invoke("Create", SCHEMA)
    duplicate = {"sourceColumn": "ts", "transform": "day", "name": "other"}
    with pytest.raises(ValueError, match="Duplicate partition field"):
        _invoke("Update", {**SCHEMA, "partitionSpec": [*SCHEMA["partitionSpec"], duplicate]})
    assert [f.name for f in catalog.load_table(TABLE).spec().fields] == ["ts_day"]


def test_delete_is_idempotent(catalog: Catalog) -> None:
    """Delete succeeds when the table is already gone."""
    _invoke("Create", SCHEMA)
    for _ in range(2):
        assert _invoke("Delete", SCHEMA) == {"PhysicalResourceId": PHYSICAL_ID}
    assert not catalog.table_exists(TABLE)
