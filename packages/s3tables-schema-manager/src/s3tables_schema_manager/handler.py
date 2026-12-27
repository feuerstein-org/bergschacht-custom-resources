"""
CloudFormation Custom Resource handler for managing Iceberg tables on S3 Tables.

This custom resource **owns the full table lifecycle**: it creates tables on
``Create``, evolves schema / partition spec / sort order on ``Update``, and
drops the table on ``Delete``.

The CDK stack should manage the **table bucket** and **namespace** via native
CloudFormation resources (``AWS::S3Tables::TableBucket`` and
``AWS::S3Tables::Namespace``).  The table itself must **not** be declared as
an ``AWS::S3Tables::Table`` resource - this custom resource replaces it.

The CDK schema definition is the **source of truth**.  The handler applies
whatever changes are needed to make the table match the desired state:
new columns are added, types are updated, documentation is set, required /
optional is adjusted, and columns absent from the definition are **removed**.
Partition specs and sort orders are likewise fully reconciled.

Expected ``ResourceProperties``::

    {
        "TableBucketArn": "arn:aws:s3tables:...:bucket/...",
        "Namespace": "my_namespace",
        "TableName": "my_table",
        "Schema": "<JSON string of IcebergSchemaDefinition>"
    }

Returned ``Data``::

    {
        "SchemaId": "0",
        "TableArn": "arn:aws:s3tables:...:bucket/.../table/<uuid>",
        "TableName": "my_table",
        "Namespace": "my_namespace"
    }

The ``Schema`` JSON follows the same structure defined in the CDK companion
module ``cdk/src/iceberg-schema.ts``.
"""

from __future__ import annotations

import logging
import os
from typing import Any

import boto3
from pydantic import ValidationError
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from .evolution import (
    apply_partition_spec,
    apply_renames,
    apply_schema,
    apply_sort_order,
    build_initial_schema,
    cleanup_stale_references,
)
from .models import ColumnDef, IcebergSchemaDefinition

logging.getLogger().setLevel(logging.INFO)
logger = logging.getLogger(__package__)

# CloudFormation limits the whole response to 4 KB
_MAX_ERROR_LENGTH = 1500


# ---------------------------------------------------------------------------
# Table ARN helper
# ---------------------------------------------------------------------------


def _get_table_arn(
    table_bucket_arn: str,
    namespace: str,
    table_name: str,
    region: str,
) -> str:
    """Fetch the real table ARN (contains a UUID) from the S3 Tables control plane."""
    client = boto3.client("s3tables", region_name=region)  # pyright: ignore[reportUnknownMemberType]
    resp = client.get_table(
        tableBucketARN=table_bucket_arn,
        namespace=namespace,
        name=table_name,
    )
    return resp["tableARN"]


# ---------------------------------------------------------------------------
# Catalog helper
# ---------------------------------------------------------------------------


def _get_catalog(table_bucket_arn: str, region: str) -> Catalog:
    """Return a pyiceberg REST catalog pointed at S3 Tables."""
    return load_catalog(
        "s3tables",
        **{
            "type": "rest",
            "uri": f"https://s3tables.{region}.amazonaws.com/iceberg",
            "warehouse": table_bucket_arn,
            "rest.sigv4-enabled": "true",
            "rest.signing-name": "s3tables",
            "rest.signing-region": region,
        },
    )


# ---------------------------------------------------------------------------
# CloudFormation Custom Resource entry point
# ---------------------------------------------------------------------------


def handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """
    CDK Provider-framework ``onEvent`` handler.

    Returns a dict consumed by the CDK custom-resource provider framework:
    ``PhysicalResourceId`` and optional ``Data``. Raising reports a failure.
    """
    props = event["ResourceProperties"]
    logger.info(
        "SchemaManager event received: RequestType=%s, table=%s.%s, bucket=%s, "
        "LogicalResourceId=%s, PhysicalResourceId=%s, StackId=%s",
        event["RequestType"],
        props["Namespace"],
        props["TableName"],
        props["TableBucketArn"],
        event.get("LogicalResourceId"),
        event.get("PhysicalResourceId"),
        event.get("StackId"),
    )
    try:
        match event["RequestType"]:
            case "Create":
                return create(props)
            case "Update":
                return update(props, event.get("OldResourceProperties", {}))
            case "Delete":
                return delete(props, event["PhysicalResourceId"])
            case other:
                raise ValueError(f"Unknown request type: {other}")  # noqa: TRY301
    except Exception as error:
        if len(str(error)) <= _MAX_ERROR_LENGTH:
            raise
        logger.exception("Full error, shortened in the CloudFormation response")
        raise RuntimeError(f"{str(error)[:_MAX_ERROR_LENGTH]}... (see the logs for the full error)") from None


def create(props: dict[str, Any]) -> dict[str, Any]:
    """Create a table with its initial schema, partition spec, and sort order."""
    schema = _parse_schema(props)
    catalog = _get_catalog(props["TableBucketArn"], os.environ["AWS_REGION"])
    table = catalog.create_table(_table_identifier(props), schema=build_initial_schema(schema.columns))  # pyright: ignore[reportUnknownMemberType]
    try:
        logger.info("Table created, applying partition spec and sort order")
        with table.transaction() as txn:
            apply_partition_spec(txn, schema.partition_spec)
            apply_sort_order(txn, schema.sort_order)
        return _response(props, table)
    except Exception:
        # The provider framework sends no Delete after a failed Create, so remove the
        # table here. Otherwise it would block the next attempt.
        logger.exception("Create failed, removing the new table")
        catalog.purge_table(_table_identifier(props))
        raise


def update(props: dict[str, Any], old_props: dict[str, Any]) -> dict[str, Any]:
    """Reconcile an existing table with the desired schema, partition spec, and sort order."""
    schema = _parse_schema(props)
    table = _get_catalog(props["TableBucketArn"], os.environ["AWS_REGION"]).load_table(_table_identifier(props))
    logger.info(
        "Current schema_id=%s, columns=%s", table.schema().schema_id, [field.name for field in table.schema().fields]
    )
    with table.transaction() as txn:
        # Renames must run first: afterwards the schema shows the new names, so the
        # reconcilers below see renamed columns as existing (no spurious delete/add)
        # and their partition/sort references follow the preserved field id.
        #
        # Here we reverse a rename (happens during a rollback) if required
        # # When undoing a rename, ignore the column's own `renamedFrom`: that rename was done in
        # an earlier deploy. Example of three deploys:
        #   1. `a`
        #   2. `b` with renamedFrom `a`
        #   3. `c` with renamedFrom `b`, plus a new, unrelated column `a`
        # Rolling back 3 has to rename `c` to `b`, and not the new `a` to `b`.
        reverted = {col.name: col for col in _reverted_renames(old_props, schema, set(table.schema().column_names))}
        apply_renames(txn, [reverted.get(col.name, col) for col in schema.columns])
        cleanup_stale_references(txn, {col.name for col in schema.columns})
        apply_schema(txn, schema.columns)
        apply_partition_spec(txn, schema.partition_spec)
        apply_sort_order(txn, schema.sort_order)
    return _response(props, table)


def delete(props: dict[str, Any], physical_id: str) -> dict[str, Any]:
    """Purge the table, accepting one that is already gone."""
    try:
        _get_catalog(props["TableBucketArn"], os.environ["AWS_REGION"]).purge_table(_table_identifier(props))
    except NoSuchTableError:
        logger.warning("Table %s not found (may already be gone)", physical_id)
    return {"PhysicalResourceId": physical_id}


def _table_identifier(props: dict[str, Any]) -> str:
    return f"{props['Namespace']}.{props['TableName']}"


def _parse_schema(props: dict[str, Any]) -> IcebergSchemaDefinition:
    """Validate and log the desired schema."""
    schema = IcebergSchemaDefinition.model_validate_json(props["Schema"])
    logger.info(
        "Desired columns=%s, partition spec=%s, sort order=%s",
        [f"{c.name}:{c.type}" for c in schema.columns],
        [f"{p.resolved_name}({p.transform}) on {p.source_column}" for p in schema.partition_spec],
        [f"{s.source_column} {s.direction}" for s in schema.sort_order],
    )
    return schema


def _reverted_renames(
    old_props: dict[str, Any], schema: IcebergSchemaDefinition, current_names: set[str]
) -> list[ColumnDef]:
    """
    Return the columns whose rename in the previous definition has to be undone.

    A CloudFormation rollback sends the older definition, which knows nothing about the
    rename. Without this the renamed column would be dropped along with its data.
    """
    try:
        previous = IcebergSchemaDefinition.model_validate_json(old_props.get("Schema", ""))
    except ValidationError:
        # An invalid definition was never applied, and must not block its own rollback.
        return []
    desired = {col.name: col for col in schema.columns}
    renamed_again = {col.renamed_from for col in schema.columns}
    result: list[ColumnDef] = []
    for col in previous.columns:
        if (
            col.renamed_from in desired
            and col.name not in desired
            # The new definition renames the column itself, so this is not a rollback.
            and col.name not in renamed_again
            # The old name is still on the table, so the rename never happened.
            and col.renamed_from not in current_names
        ):
            old_column = desired[col.renamed_from]
            result.append(old_column.model_copy(update={"renamed_from": col.name}))
    return result


def _response(props: dict[str, Any], table: Table) -> dict[str, Any]:
    """Build the provider-framework response, exposing the table's attributes to ``Fn::GetAtt``."""
    bucket_arn, namespace, table_name = props["TableBucketArn"], props["Namespace"], props["TableName"]
    schema_id = table.schema().schema_id
    table_arn = _get_table_arn(bucket_arn, namespace, table_name, os.environ["AWS_REGION"])
    logger.info("Table ready (schema_id=%s, arn=%s)", schema_id, table_arn)
    return {
        "PhysicalResourceId": f"{bucket_arn}|{namespace}|{table_name}",
        "Data": {
            "SchemaId": str(schema_id),
            "TableArn": table_arn,
            "TableName": table_name,
            "Namespace": namespace,
        },
    }
