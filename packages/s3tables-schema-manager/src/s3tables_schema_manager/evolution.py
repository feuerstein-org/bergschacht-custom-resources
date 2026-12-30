"""
Iceberg schema, partition-spec, and sort-order evolution helpers.

Each ``_apply_*`` function reconciles the **current** table state with the
desired definition, handling no-op cases is done by py-iceberg.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from pyiceberg.schema import Schema
from pyiceberg.table import Transaction
from pyiceberg.table.update.schema import UpdateSchema
from pyiceberg.transforms import VoidTransform
from pyiceberg.types import IcebergType, ListType, MapType, NestedField, PrimitiveType, StructType

if TYPE_CHECKING:
    from .models import ColumnDef, PartitionFieldDef, SortFieldDef

logger = logging.getLogger(__package__)

# ---------------------------------------------------------------------------
# Schema evolution
# ---------------------------------------------------------------------------


def apply_renames(txn: Transaction, columns: list[ColumnDef]) -> None:
    """
    Apply column renames declared via ``ColumnDef.renamed_from``.

    A true Iceberg ``rename_column`` preserves the field id and all existing
    data as well as doesn't interfer with partition spec or sort order.

    Run this function before deleting old columns or changing the schema. The
    function is idempotent and will have no effect if the rename is alraedy in place.

    Raises if a rename target collides with a *different* live column
    """
    current_names = {field.name for field in txn.table_metadata.schema().fields}

    renames: list[tuple[str, str]] = []
    for col in columns:
        if not col.renamed_from or col.renamed_from not in current_names:
            # No-op because already renamed or no renames.
            continue
        if col.name in current_names:
            raise ValueError(
                f"Cannot rename '{col.renamed_from}' -> '{col.name}': a different column named "
                f"'{col.name}' already exists on the table. If this deploy also deletes the old "
                f"'{col.name}', split it across two deploys - first deploy the deletion of "
                f"'{col.name}', then deploy the rename of '{col.renamed_from}' into that name. "
                "Doing both at once is not supported."
            )
        renames.append((col.renamed_from, col.name))

    if not renames:
        return

    with txn.update_schema() as update:
        for old_name, new_name in renames:
            logger.info("Renaming column %s -> %s", old_name, new_name)
            update.rename_column(old_name, new_name)

    logger.info("Renames staged")


def _type_shape(iceberg_type: IcebergType) -> Any:
    """Return a comparable form of a type, without the field ids and docs of nested fields."""
    match iceberg_type:
        case StructType():
            return [(f.name, f.required, _type_shape(f.field_type)) for f in iceberg_type.fields]
        case ListType():
            return "list", _type_shape(iceberg_type.element_type)
        case MapType():
            return "map", _type_shape(iceberg_type.key_type), _type_shape(iceberg_type.value_type)
        case _:
            return str(iceberg_type)


def apply_schema(txn: Transaction, columns: list[ColumnDef]) -> None:
    """
    Reconcile the table's current Iceberg schema with the desired column list.

    Pyiceberg will internally handle no-op changes and will not commit them.
    This means we can simply attempt to apply the desired schema.

    The desired column list is the **source of truth**:

    * New columns are **added**.
    * Type changes are **applied** (the Iceberg spec allows certain promotions;
      pyiceberg will raise if a change is invalid).
    * ``required`` / ``optional`` transitions are applied.
    * Documentation is updated.
    * Columns present in the table but **absent** from *columns* are **deleted**.

    The same applies to the fields of nested structs. Field order is ignored.
    """
    with txn.update_schema() as update:
        _update_struct(update, (), txn.table_metadata.schema().as_struct(), build_initial_schema(columns).as_struct())

    logger.info("Schema staged")


def _update_struct(update: UpdateSchema, path: tuple[str, ...], current: StructType, desired: StructType) -> None:
    """Add, update and delete the fields of the struct at *path*. An empty path is the table itself."""
    current_fields = {field.name: field for field in current.fields}
    for field in desired.fields:
        field_path = (*path, field.name)
        if existing := current_fields.pop(field.name, None):
            _update_field(update, field_path, existing, field)
        else:
            logger.info("Adding column %s (%s)", ".".join(field_path), field.field_type)
            update.add_column(field_path, field.field_type, doc=field.doc, required=field.required)

    # Remove fields not in the desired schema
    # TODO: Support `renamedFrom`, `doc` and `required` for struct fields, by letting `type` be an object
    # as well as a string. Until then, renaming a struct field deletes it and adds an empty one.
    for name in current_fields:
        logger.info("Deleting column %s (absent from desired schema)", ".".join((*path, name)))
        update.delete_column((*path, name))


def _update_field(update: UpdateSchema, path: tuple[str, ...], current: NestedField, desired: NestedField) -> None:
    """Update a single field, including everything nested inside its type."""
    new_type = None
    match current.field_type, desired.field_type:
        case StructType() as old, StructType() as new:
            _update_struct(update, path, old, new)
        case ListType() as old, ListType() as new:
            _update_field(update, (*path, "element"), old.element_field, new.element_field)
        # Iceberg does not allow any change to map keys
        case MapType() as old, MapType() as new if _type_shape(old.key_type) == _type_shape(new.key_type):
            _update_field(update, (*path, "value"), old.value_field, new.value_field)
        case PrimitiveType(), PrimitiveType():
            # pyiceberg only accepts a new type for primitives, and checks that the promotion is valid
            new_type = desired.field_type
        case old, new:
            raise ValueError(
                f"Cannot change '{'.'.join(path)}' from {old} to {new} in place. To apply this change, "
                "drop it and re-add it with the new type - note this discards its existing data."
            )

    doc = desired.doc
    # Setting doc to None doesn't clear it, need to explicitly set to empty string.
    # Docs inside a type cannot be declared yet, so leave those alone.
    if doc is None and current.doc is not None and len(path) == 1:
        doc = ""
    update.update_column(path, field_type=new_type, required=desired.required, doc=doc)


def cleanup_stale_references(txn: Transaction, desired_column_names: set[str]) -> None:
    """
    Remove partition and sort order references to columns about to be deleted.

    Must run **before** :func:`apply_schema` so that column deletions do not
    conflict with existing partition-spec or sort-order references.
    """
    meta = txn.table_metadata
    current_column_names = {f.name for f in meta.schema().fields}
    columns_being_removed = current_column_names - desired_column_names

    if not columns_being_removed:
        return

    # Build source-id -> column-name lookup from the *current* schema.
    id_to_name: dict[int, str] = {f.field_id: f.name for f in meta.schema().fields}

    # Find all partition fields referencing columns being removed
    stale_partition_names = [
        f.name
        for f in meta.spec().fields
        if not isinstance(f.transform, VoidTransform)  # pyright: ignore[reportUnknownMemberType]
        and id_to_name.get(f.source_id) in columns_being_removed
    ]
    if stale_partition_names:
        with txn.update_spec() as spec_update:
            for name in stale_partition_names:
                logger.info(
                    "Pre-cleanup: removing partition field %s (source column being deleted)",
                    name,
                )
                spec_update.remove_field(name)

    # Get the currently sorted field by id
    current_sort = next(so for so in meta.sort_orders if so.order_id == meta.default_sort_order_id)
    has_stale_sort = any(id_to_name.get(sf.source_id) in columns_being_removed for sf in current_sort.fields)
    if has_stale_sort:
        logger.info("Pre-cleanup: clearing sort order (source columns being deleted)")
        with txn.update_sort_order() as _:
            pass  # Empty builder -> unsorted


# ---------------------------------------------------------------------------
# Partition spec evolution
# ---------------------------------------------------------------------------


def apply_partition_spec(txn: Transaction, partition_spec: list[PartitionFieldDef]) -> None:
    """
    Reconcile the table's partition spec with the desired definition.

    * Missing partition fields are **added**.
    * Partition fields whose name changed are **renamed**. Default names contain the
      column name, so this also happens when the column is renamed.
    * Partition fields present in the table but absent from *partition_spec*
      are **removed** (voided).
    """
    current_fields = {
        f.name: f
        for f in txn.table_metadata.spec().fields
        if not isinstance(f.transform, VoidTransform)  # pyright: ignore[reportUnknownMemberType]
    }
    desired_names = {part.resolved_name for part in partition_spec}

    with txn.update_spec() as spec_update:
        for part in partition_spec:
            transform = part.iceberg_transform
            name = part.resolved_name
            source_id = txn.table_metadata.schema().find_field(part.source_column).field_id
            # The same field under a name that is no longer wanted, so it was renamed
            old_name = next(
                (
                    f.name
                    for f in current_fields.values()
                    if f.source_id == source_id and f.transform == transform and f.name not in desired_names  # pyright: ignore[reportUnknownMemberType]
                ),
                None,
            )

            # Add new partition fields / update name or transform if changed
            if name not in current_fields and old_name:
                logger.info("Renaming partition field %s -> %s", old_name, name)
                spec_update.rename_field(old_name, name)
                desired_names.add(old_name)  # Renamed, so don't remove it below
            elif name not in current_fields:
                logger.info(
                    "Adding partition field %s (%s) on column %s",
                    name,
                    part.transform,
                    part.source_column,
                )
                spec_update.add_field(
                    source_column_name=part.source_column,
                    transform=transform,
                    partition_field_name=name,
                )
            else:  # If not...
                existing = current_fields[name]

                # Check if either the source column or the transform has changed.
                # If so, we have to remove and re-add the field, this is because pyiceberg
                # does not support updating the source column or transform of an existing partition field.
                if existing.source_id != source_id or existing.transform != transform:  # pyright: ignore[reportUnknownMemberType]
                    logger.info(
                        "Updating partition field %s: removing and re-adding with new source id/transform "
                        "(id=%s, transform=%s)",
                        name,
                        source_id,
                        transform,
                    )
                    spec_update.remove_field(name)
                    spec_update.add_field(
                        source_column_name=part.source_column,
                        transform=transform,
                        partition_field_name=name,
                    )

        # Remove partition fields not in the desired spec
        for name in current_fields:
            if name not in desired_names:
                logger.info("Removing partition field %s", name)
                spec_update.remove_field(name)

    logger.info("Partition spec staged")


# ---------------------------------------------------------------------------
# Sort order evolution
# ---------------------------------------------------------------------------


def apply_sort_order(txn: Transaction, sort_order: list[SortFieldDef]) -> None:
    """
    Replace the table's sort order with the desired definition.

    If *sort_order* is empty the table is set to unsorted - Iceberg will record
    a new empty sort order entry since sort orders are immutable and append-only.
    The sort order is only replaced when it differs from the current state.
    """
    with txn.update_sort_order() as builder:
        for sf in sort_order:
            if sf.direction == "asc":
                builder.asc(
                    sf.source_column,
                    transform=sf.iceberg_transform,
                    null_order=sf.iceberg_null_order,
                )
            else:
                builder.desc(
                    sf.source_column,
                    transform=sf.iceberg_transform,
                    null_order=sf.iceberg_null_order,
                )

    logger.info("Sort order staged")


# ---------------------------------------------------------------------------
# Initial schema builder
# ---------------------------------------------------------------------------


def build_initial_schema(columns: list[ColumnDef]) -> Schema:
    """
    Build a pyiceberg :class:`Schema` from column definitions.

    Used when creating a brand-new table via ``catalog.create_table()``.
    Field IDs are placeholders - ``create_table`` calls
    ``assign_fresh_schema_ids`` internally before sending to the server.
    """
    return Schema(
        *(
            NestedField(
                field_id=i,
                name=col.name,
                field_type=col.iceberg_type,
                required=col.required,
                doc=col.doc,
            )
            for i, col in enumerate(columns, 1)
        )
    )
