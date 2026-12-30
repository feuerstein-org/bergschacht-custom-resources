# S3 Tables schema manager for AWS CDK

`@feuerstein-org/s3tables-schema-manager` provides CDK constructs and the matching Python Lambda bundle for creating and evolving Iceberg tables on Amazon S3 Tables.

## Installation

Install the package with its CDK peer dependencies:

```sh
pnpm add @feuerstein-org/s3tables-schema-manager aws-cdk-lib constructs
```

## Usage

```ts
import { IcebergTable, SchemaManagerProvider } from '@feuerstein-org/s3tables-schema-manager';

// tableBucket, namespace, and encryptionKey are existing CDK constructs.
const manager = new SchemaManagerProvider(stack, 'SchemaManager', {
  tableBucket,
  encryptionKey,
});
const events = new IcebergTable(stack, 'Events', {
  serviceToken: manager.serviceToken,
  tableBucket,
  namespace,
  tableName: 'events',
  schema: {
    columns: [
      { name: 'id', type: 'string', required: true },
      { name: 'event_time', type: 'timestamptz' },
    ],
    partitionSpec: [{ sourceColumn: 'event_time', transform: 'day' }],
  },
});
```

Create one `SchemaManagerProvider` per stack and share its `serviceToken` between tables.

The policy of `encryptionKey` must allow `maintenance.s3tables.amazonaws.com` to use `kms:GenerateDataKey` and `kms:Decrypt`. Otherwise S3 Tables refuses to create tables. See [Permission requirements for S3 Tables SSE-KMS encryption](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-kms-permissions.html).

## How it works

Each `IcebergTable` is a CloudFormation custom resource. When its definition changes, CloudFormation calls the Lambda, which uses [PyIceberg](https://py.iceberg.apache.org/) to make the table match the definition. An update commits all of its changes in one transaction, or none of them.

- The Lambda adds new columns and **deletes columns that are missing from the definition** (this is a breaking change! However it can normally be rolled back via iceberg if required).
- The Lambda replaces the partition spec and the sort order if they differ.
- If you remove an `IcebergTable` from your stack, the table stays. To delete the table and its data instead, set `removalPolicy` to `RemovalPolicy.DESTROY`.

## Pitfalls

### Renaming a column

**WARNING**: If you only change `name`, the Lambda deletes the old column and adds an empty one! To keep the data, set `renamedFrom`:

```ts
{ name: 'event_time', type: 'timestamptz', renamedFrom: 'timestamp' }
```

Leave `renamedFrom` in place until every environment has deployed the rename. An environment that skips that deploy loses the column's data. This can happen when a pipeline replaces a waiting release with a newer one. After the rename, `renamedFrom` has no effect, so you can keep it until you want to reuse the old name. Remove it in its own deploy before you reuse the name.

A partition field without a `name` is called `<column>_<transform>`, for example `timestamp_day`. Renaming the column also renames that partition field, here to `event_time_day`. Set `name` if you want it to stay the same.

### Rolling back

A rollback applies the previous definition:

- A renamed column gets its old name back and keeps its data. Reverting the commit does the same, as long as the deployed definition still has `renamedFrom`.
- **An added column is deleted, along with any data written to it!**
- A deleted column comes back empty. If it was required, the rollback fails.
- A promoted type cannot be reversed, so the rollback fails.

### Schema drift

The Lambda runs only when the resource's properties change, so it does not detect changes made outside CDK. The next schema change reverts them, which includes deleting any column that someone added by hand. Make all schema changes in CDK.

### Struct fields

**Required fields and doc comments inside a `struct` are not supported yet.** Struct fields are always optional, so they can be null. `required` and `doc` apply only to the column itself, so describe the fields in the column's `doc`:

**WARNING**: `renamedFrom` is not supported inside a `struct` yet. If you rename a struct field, the Lambda deletes the old field and adds an empty one!

```ts
{ name: 'bids', type: 'list<struct<px:decimal(18,8),sz:decimal(18,8)>>', doc: 'Best first. px = price, sz = size' }
```

### Unsupported changes

These changes fail the deployment and leave the table unchanged:

- Adding a required column to an existing table, or making an optional column required. To get a required column, add it as optional and fill in every row. Then make it required outside CDK, for example with PyIceberg's `update_schema(allow_incompatible_changes=True)`, and set `required: true` in CDK later.
- Changing a type, except for [Iceberg type promotions](https://iceberg.apache.org/spec/#schema-evolution) such as `int` to `long`. Promotions also work inside `list`, `map`, and `struct` types, but you cannot change map keys at all.
- Changing the table name, namespace, or table bucket of an existing `IcebergTable`.
- Creating a table that already exists, for example one that an earlier stack retained.
