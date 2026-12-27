import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as cdk from 'aws-cdk-lib/core';
import { Annotations, Match, Template } from 'aws-cdk-lib/assertions';
import * as kms from 'aws-cdk-lib/aws-kms';
import * as s3tables from '@aws-cdk/aws-s3tables-alpha';
import { AwsSolutionsChecks } from 'cdk-nag';
import { IcebergTable, SchemaManagerProvider, type IcebergSchemaDefinition } from '../src/index.ts';

const directories: string[] = [];
afterEach(() => {
  for (const directory of directories.splice(0))
    rmSync(directory, { recursive: true, force: true });
});

const schema: IcebergSchemaDefinition = {
  columns: [
    { name: 'id', type: 'string', required: true },
    { name: 'event_time', type: 'timestamptz', renamedFrom: 'timestamp' },
  ],
  partitionSpec: [{ sourceColumn: 'event_time', transform: 'day' }],
  sortOrder: [{ sourceColumn: 'event_time', direction: 'desc', nullOrder: 'nulls-last' }],
};

/** Synthesize the constructs into a temporary app. */
function fixture(crossStack = false) {
  const outdir = mkdtempSync(join(tmpdir(), 's3tables-cdk-test-'));
  directories.push(outdir);
  const app = new cdk.App({ outdir });
  const stack = new cdk.Stack(app, 'Tables');
  const storage = crossStack ? new cdk.Stack(app, 'Storage') : stack;
  const key = new kms.Key(storage, 'Encryption');
  const bucket = new s3tables.TableBucket(storage, 'AnalyticsBucket', {
    tableBucketName: 'analytics-tables',
    encryption: s3tables.TableBucketEncryption.KMS,
    encryptionKey: key,
  });
  const namespace = new s3tables.Namespace(stack, 'Namespace', {
    tableBucket: bucket,
    namespaceName: 'analytics',
  });
  const provider = new SchemaManagerProvider(stack, 'TableManager', {
    tableBucket: bucket,
    encryptionKey: key,
  });
  const table = new IcebergTable(stack, 'Events', {
    serviceToken: provider.serviceToken,
    tableBucket: bucket,
    namespace,
    tableName: 'events',
    schema,
  });
  return { app, stack, key, bucket, namespace, provider, table };
}

describe('schema manager constructs', () => {
  test('serializes the schema contract, orders namespace creation and exposes attributes', () => {
    const { stack, bucket, table } = fixture();
    const template = Template.fromStack(stack);
    const namespaceId = Object.keys(template.findResources('AWS::S3Tables::Namespace'))[0]!;
    template.hasResource('AWS::CloudFormation::CustomResource', {
      Properties: Match.objectLike({
        TableBucketArn: stack.resolve(bucket.tableBucketArn),
        Namespace: 'analytics',
        TableName: 'events',
        Schema: JSON.stringify(schema),
      }),
      DependsOn: Match.arrayWith([namespaceId]),
      DeletionPolicy: 'Retain',
      UpdateReplacePolicy: 'Retain',
    });
    const resourceId = Object.keys(
      template.findResources('AWS::CloudFormation::CustomResource')
    )[0]!;
    expect(stack.resolve(table.tableArn)).toEqual({ 'Fn::GetAtt': [resourceId, 'TableArn'] });
    expect(stack.resolve(table.schemaId)).toEqual({ 'Fn::GetAtt': [resourceId, 'SchemaId'] });
    expect(table.tableName).toBe('events');
    template.resourceCountIs('AWS::S3Tables::Table', 0);
  });

  test('scopes lifecycle and encryption permissions to supplied resources', () => {
    const { stack, bucket, key } = fixture();
    const template = Template.fromStack(stack);
    template.hasResourceProperties('AWS::IAM::Policy', {
      PolicyDocument: {
        Version: '2012-10-17',
        Statement: Match.arrayWith([
          {
            Sid: 'AllowS3TablesTableManagement',
            Effect: 'Allow',
            Action: [
              's3tables:CreateTable',
              's3tables:DeleteTable',
              's3tables:GetTable',
              's3tables:GetTableData',
              's3tables:GetTableMetadataLocation',
              's3tables:UpdateTableMetadataLocation',
              's3tables:GetTableBucket',
              's3tables:GetNamespace',
              's3tables:ListNamespaces',
              's3tables:ListTables',
              's3tables:PutTableData',
            ],
            Resource: stack.resolve([bucket.tableBucketArn, `${bucket.tableBucketArn}/*`]),
          },
          {
            Effect: 'Allow',
            Action: ['kms:Decrypt', 'kms:Encrypt', 'kms:ReEncrypt*', 'kms:GenerateDataKey*'],
            Resource: stack.resolve(key.keyArn),
          },
        ]),
      },
    });
  });

  test.each([false, true])(
    'suppresses justified IAM findings for arbitrary resource IDs (cross stack: %s)',
    (crossStack) => {
      const { stack, provider } = fixture(crossStack);
      cdk.Aspects.of(provider).add(new AwsSolutionsChecks({ verbose: true }));
      Template.fromStack(stack);
      Annotations.fromStack(stack).hasNoError('*', Match.anyValue());
    }
  );

  test('rejects dangerous rename collisions before emitting a table resource', () => {
    const { stack, bucket, namespace, provider } = fixture();
    expect(
      () =>
        new IcebergTable(stack, 'Invalid', {
          serviceToken: provider.serviceToken,
          tableBucket: bucket,
          namespace,
          tableName: 'invalid',
          schema: {
            columns: [
              { name: 'old', type: 'string' },
              { name: 'new', type: 'string', renamedFrom: 'old' },
            ],
          },
        })
    ).toThrow(/collides with a live column/);
    Template.fromStack(stack).resourceCountIs('AWS::CloudFormation::CustomResource', 1);
  });
});
