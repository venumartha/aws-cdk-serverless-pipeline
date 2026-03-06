import * as cdk from 'aws-cdk-lib';
import { Template, Match } from 'aws-cdk-lib/assertions';
import { ServerlessPipelineStack } from '../lib/serverless-pipeline-stack';

describe('ServerlessPipelineStack', () => {
  let template: Template;

  beforeAll(() => {
    const app = new cdk.App();
    const stack = new ServerlessPipelineStack(app, 'TestStack', {
      env: { account: '123456789012', region: 'us-east-1' },
    });
    template = Template.fromStack(stack);
  });

  test('Creates Kinesis Data Stream with 2 shards', () => {
    template.hasResourceProperties('AWS::Kinesis::Stream', {
      ShardCount: 2,
      RetentionPeriodHours: 24,
    });
  });

  test('Creates DynamoDB table with correct keys', () => {
    template.hasResourceProperties('AWS::DynamoDB::Table', {
      KeySchema: Match.arrayWith([
        { AttributeName: 'eventId', KeyType: 'HASH' },
        { AttributeName: 'timestamp', KeyType: 'RANGE' },
      ]),
      BillingMode: 'PAY_PER_REQUEST',
      PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
    });
  });

  test('Creates two Lambda functions', () => {
    template.resourceCountIs('AWS::Lambda::Function', 2);
  });

  test('Lambda functions have X-Ray tracing enabled', () => {
    template.allResourcesProperties('AWS::Lambda::Function', {
      TracingConfig: { Mode: 'Active' },
    });
  });

  test('Creates S3 bucket with versioning enabled', () => {
    template.hasResourceProperties('AWS::S3::Bucket', {
      VersioningConfiguration: { Status: 'Enabled' },
    });
  });

  test('Creates Kinesis Firehose delivery stream', () => {
    template.resourceCountIs('AWS::KinesisFirehose::DeliveryStream', 1);
  });

  test('Creates SNS topic for alerts', () => {
    template.resourceCountIs('AWS::SNS::Topic', 1);
  });

  test('Creates CloudWatch dashboard', () => {
    template.hasResourceProperties('AWS::CloudWatch::Dashboard', {
      DashboardName: 'ServerlessPipelineDashboard',
    });
  });

  test('Stack has correct outputs', () => {
    template.hasOutput('StreamName', {});
    template.hasOutput('EventsTableName', {});
    template.hasOutput('DeliveryBucketName', {});
  });
});
