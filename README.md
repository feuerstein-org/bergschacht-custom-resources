# Bergschacht Custom Resources

A repository for reusable CDK constructs and their Python custom-resource handlers.

Python development uses a [uv workspace](https://docs.astral.sh/uv/concepts/workspaces/). The CDK package lives in `cdk/`, outside the Python workspace.

## Workspace Structure

```
bergschacht-custom-resources/
├── pyproject.toml                  # Workspace root (defines uv members)
├── cdk/                           # npm construct package, tests, compiled output, bundled ZIP
├── packages/
│   └── s3tables-schema-manager/
│       ├── pyproject.toml          # Same version as cdk/package.json
│       └── src/s3tables_schema_manager/
│           ├── __init__.py         # Package metadata
│           ├── types.py            # Iceberg type & transform parsing
│           ├── models.py           # Pydantic models (schema definition)
│           ├── evolution.py        # Schema / partition / sort evolution
│           └── handler.py          # Lambda entry point, create / update / delete
└── .github/
    └── workflows/
        ├── publish.yml
        └── test.yml
```

## Packages

### s3tables-schema-manager

There's currently no way to manage and evolve S3Tables schema in CDK - this package solves this!

CDK Custom Resource that **owns the full Iceberg table lifecycle** on S3 Tables: it creates tables on `Create`, evolves schema / partition spec / sort order on `Update`, and drops the table on `Delete`. The CDK schema definition is the source of truth - columns, partition specs, and sort orders are fully reconciled using [PyIceberg](https://py.iceberg.apache.org/).

**Lambda handler:** `s3tables_schema_manager.handler.handler`

The handler runs behind CDK's [provider framework](https://docs.aws.amazon.com/cdk/api/v2/docs/aws-cdk-lib.custom_resources-readme.html).

For installation and usage, see the [npm package README](cdk/README.md).

## Adding a New Custom Resource

1. Create a new directory under `packages/`:

   ```
   packages/my-custom-resource/
   ├── pyproject.toml
   └── src/my_custom_resource/
       ├── __init__.py
       └── handler.py
   ```

2. Give it a `pyproject.toml`:

   ```toml
   [project]
   name = "my-custom-resource"
   version = "0.1.0"
   dependencies = ["boto3"]
   ```

3. Add its tests under `packages/my-custom-resource/tests/`. CI picks them up automatically.

4. Add its constructs, bundled asset, and contract tests to a versioned CDK package. Publish compatible constructs and handler code together. Independently versioned helpers should have their own npm package rather than a shared mutable artifact.

## Development

```bash
mise run install        # Install all dependencies
mise run test           # Run Python and CDK tests
mise run test-package   # Build, test and pack the npm package
mise run lint           # Check linting
mise run lint-fix       # Auto-fix lint issues
```

## Publishing a new version

1. Set the same new version in `cdk/package.json` and `packages/s3tables-schema-manager/pyproject.toml`.
2. Run `uv lock` to update `uv.lock`.
3. Commit and push the changes to `master`.
4. Draft a [new GitHub release](https://github.com/feuerstein-org/bergschacht-custom-resources/releases/new).
5. Set the tag and the title to the new version, for example `s3tables-schema-manager/v0.4.0`.
6. Describe what changed, then publish the release.

The [publish workflow](.github/workflows/publish.yml) then builds the package, tests it, and publishes it to npm.
