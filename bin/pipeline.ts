#!/usr/bin/env node
import 'source-map-support/register';
import * as cdk from 'aws-cdk-lib';
import { ServerlessPipelineStack } from '../lib/serverless-pipeline-stack';

const app = new cdk.App();

const env = {
  account: process.env.CDK_DEFAULT_ACCOUNT,
  region: process.env.CDK_DEFAULT_REGION ?? 'us-east-1',
};

new ServerlessPipelineStack(app, 'ServerlessPipelineStack', {
  env,
  stackName: 'serverless-data-pipeline',
  description: 'Event-driven serverless data pipeline: Kinesis → Lambda → Firehose → DynamoDB',
  tags: {
    Project: 'serverless-pipeline',
    Owner: 'venumartha',
    Environment: 'production',
  },
});

app.synth();
