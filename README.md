# aws-cdk-serverless-pipeline

> Event-driven serverless data pipeline using AWS CDK, Lambda, Kinesis Firehose, and DynamoDB — production-ready IaC template with CloudWatch observability.

## Architecture

```
Producer → Kinesis Data Stream → Lambda (Ingest) → DynamoDB
                ↓
         Kinesis Firehose → Lambda (Transform) → S3 (Parquet/GZIP)
                ↓
         CloudWatch Dashboard + SNS Alerts
```

## Features

- **Real-time ingestion** via Kinesis Data Stream (2 shards, 24h retention)
- **Idempotent processing** with DynamoDB as the event store (TTL-based expiry, GSI for queries)
- **Batch item failure reporting** — partial batch success on Lambda errors
- **Firehose delivery** to S3 with Lambda transformation, GZIP compression, and Hive-style partitioning
- **Full observability**: CloudWatch alarms for errors & iterator age lag, unified dashboard
- **Security**: KMS encryption on Kinesis, S3 server-side encryption, least-privilege IAM roles
- **IaC**: 100% AWS CDK v2 (TypeScript) — no ClickOps

## Tech Stack

| Layer | Service |
|---|---|
| IaC | AWS CDK v2 (TypeScript) |
| Ingestion | Amazon Kinesis Data Streams |
| Compute | AWS Lambda (Node.js 20.x) |
| Storage | Amazon DynamoDB + Amazon S3 |
| Delivery | Amazon Kinesis Data Firehose |
| Observability | Amazon CloudWatch |
| Alerting | Amazon SNS |

## Prerequisites

- Node.js 20+
- AWS CLI configured (`aws configure`)
- AWS CDK CLI (`npm install -g aws-cdk`)
- AWS account bootstrapped (`cdk bootstrap`)

## Getting Started

```bash
# Install dependencies
npm install

# Build TypeScript
npm run build

# Preview changes (no deployment)
cdk diff

# Deploy to AWS
cdk deploy

# Run tests
npm test

# Destroy stack
cdk destroy
```

## Project Structure

```
├── bin/
│   └── pipeline.ts           # CDK App entry point
├── lib/
│   └── serverless-pipeline-stack.ts  # Main CDK Stack
├── lambda/
│   ├── ingest/
│   │   └── index.ts          # Kinesis → DynamoDB handler
│   └── transform/
│       └── index.ts          # Firehose transformation handler
├── test/
│   └── pipeline.test.ts      # CDK Assertions tests
├── cdk.json
├── tsconfig.json
└── package.json
```

## Sending Test Events

```bash
# Put a test record onto the Kinesis stream
aws kinesis put-record \
  --stream-name pipeline-ingest-stream \
  --partition-key "test-key" \
  --data "$(echo '{"eventId":"test-001","source":"api-gateway","eventType":"user.signup","payload":{"userId":"u123","email":"test@example.com"},"timestamp":"'$(date -u +%Y-%m-%dT%H:%M:%SZ)'"}' | base64)"
```

## Monitoring

After deployment, open the CloudWatch Dashboard:

```
https://console.aws.amazon.com/cloudwatch/home?region=us-east-1#dashboards:name=ServerlessPipelineDashboard
```

## Author

**Venu Gopal Martha** — Senior Software Engineer
[LinkedIn](https://linkedin.com/in/venu-gopal-martha-239356172) | [GitHub](https://github.com/venumartha)
