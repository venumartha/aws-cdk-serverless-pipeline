import * as cdk from 'aws-cdk-lib';
import * as kinesis from 'aws-cdk-lib/aws-kinesis';
import * as firehose from 'aws-cdk-lib/aws-kinesisfirehose';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as lambdaEventSources from 'aws-cdk-lib/aws-lambda-event-sources';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import * as cloudwatchActions from 'aws-cdk-lib/aws-cloudwatch-actions';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as snsSubscriptions from 'aws-cdk-lib/aws-sns-subscriptions';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as logs from 'aws-cdk-lib/aws-logs';
import { Construct } from 'constructs';
import * as path from 'path';

export class ServerlessPipelineStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // ─── S3 Bucket for Firehose delivery ────────────────────────────────────
    const deliveryBucket = new s3.Bucket(this, 'DeliveryBucket', {
      bucketName: `serverless-pipeline-delivery-${this.account}`,
      versioned: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      lifecycleRules: [
        {
          id: 'archive-after-90-days',
          transitions: [
            {
              storageClass: s3.StorageClass.INTELLIGENT_TIERING,
              transitionAfter: cdk.Duration.days(90),
            },
          ],
        },
      ],
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    // ─── DynamoDB Table ──────────────────────────────────────────────────────
    const eventsTable = new dynamodb.Table(this, 'EventsTable', {
      tableName: 'pipeline-events',
      partitionKey: { name: 'eventId', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'timestamp', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      pointInTimeRecovery: true,
      encryption: dynamodb.TableEncryption.AWS_MANAGED,
      stream: dynamodb.StreamViewType.NEW_AND_OLD_IMAGES,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
      timeToLiveAttribute: 'ttl',
    });

    // Global Secondary Index for querying by source
    eventsTable.addGlobalSecondaryIndex({
      indexName: 'source-timestamp-index',
      partitionKey: { name: 'source', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'timestamp', type: dynamodb.AttributeType.STRING },
      projectionType: dynamodb.ProjectionType.ALL,
    });

    // ─── Kinesis Data Stream ─────────────────────────────────────────────────
    const dataStream = new kinesis.Stream(this, 'DataStream', {
      streamName: 'pipeline-ingest-stream',
      shardCount: 2,
      retentionPeriod: cdk.Duration.hours(24),
      encryption: kinesis.StreamEncryption.KMS,
    });

    // ─── Lambda: Ingest Handler ──────────────────────────────────────────────
    const ingestLogGroup = new logs.LogGroup(this, 'IngestLogGroup', {
      logGroupName: '/aws/lambda/pipeline-ingest-handler',
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    const ingestHandler = new lambda.Function(this, 'IngestHandler', {
      functionName: 'pipeline-ingest-handler',
      runtime: lambda.Runtime.NODEJS_20_X,
      code: lambda.Code.fromAsset(path.join(__dirname, '../lambda/ingest')),
      handler: 'index.handler',
      timeout: cdk.Duration.seconds(60),
      memorySize: 512,
      reservedConcurrentExecutions: 10,
      logGroup: ingestLogGroup,
      environment: {
        TABLE_NAME: eventsTable.tableName,
        STREAM_NAME: dataStream.streamName,
        LOG_LEVEL: 'INFO',
        POWERTOOLS_SERVICE_NAME: 'ingest-handler',
      },
      tracing: lambda.Tracing.ACTIVE,
    });

    // Kinesis event source trigger
    ingestHandler.addEventSource(
      new lambdaEventSources.KinesisEventSource(dataStream, {
        startingPosition: lambda.StartingPosition.TRIM_HORIZON,
        batchSize: 100,
        bisectBatchOnError: true,
        retryAttempts: 3,
        reportBatchItemFailures: true,
      })
    );

    eventsTable.grantWriteData(ingestHandler);
    dataStream.grantRead(ingestHandler);

    // ─── Lambda: Transform Handler ───────────────────────────────────────────
    const transformLogGroup = new logs.LogGroup(this, 'TransformLogGroup', {
      logGroupName: '/aws/lambda/pipeline-transform-handler',
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    const transformHandler = new lambda.Function(this, 'TransformHandler', {
      functionName: 'pipeline-transform-handler',
      runtime: lambda.Runtime.NODEJS_20_X,
      code: lambda.Code.fromAsset(path.join(__dirname, '../lambda/transform')),
      handler: 'index.handler',
      timeout: cdk.Duration.seconds(300),
      memorySize: 1024,
      logGroup: transformLogGroup,
      environment: {
        TABLE_NAME: eventsTable.tableName,
        BUCKET_NAME: deliveryBucket.bucketName,
        LOG_LEVEL: 'INFO',
      },
      tracing: lambda.Tracing.ACTIVE,
    });

    eventsTable.grantReadData(transformHandler);
    deliveryBucket.grantWrite(transformHandler);

    // ─── Firehose Delivery Stream ────────────────────────────────────────────
    const firehoseRole = new iam.Role(this, 'FirehoseRole', {
      assumedBy: new iam.ServicePrincipal('firehose.amazonaws.com'),
    });

    deliveryBucket.grantReadWrite(firehoseRole);
    transformHandler.grantInvoke(firehoseRole);
    dataStream.grantRead(firehoseRole);

    const firehoseLogGroup = new logs.LogGroup(this, 'FirehoseLogGroup', {
      logGroupName: '/aws/kinesisfirehose/pipeline-delivery',
      retention: logs.RetentionDays.ONE_WEEK,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    const deliveryStream = new firehose.CfnDeliveryStream(this, 'DeliveryStream', {
      deliveryStreamName: 'pipeline-delivery-stream',
      deliveryStreamType: 'KinesisStreamAsSource',
      kinesisStreamSourceConfiguration: {
        kinesisStreamArn: dataStream.streamArn,
        roleArn: firehoseRole.roleArn,
      },
      extendedS3DestinationConfiguration: {
        bucketArn: deliveryBucket.bucketArn,
        roleArn: firehoseRole.roleArn,
        prefix: 'events/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/',
        errorOutputPrefix: 'errors/year=!{timestamp:yyyy}/month=!{timestamp:MM}/!{firehose:error-output-type}/',
        bufferingHints: {
          intervalInSeconds: 300,
          sizeInMBs: 128,
        },
        compressionFormat: 'GZIP',
        processingConfiguration: {
          enabled: true,
          processors: [
            {
              type: 'Lambda',
              parameters: [
                {
                  parameterName: 'LambdaArn',
                  parameterValue: `${transformHandler.functionArn}:$LATEST`,
                },
                {
                  parameterName: 'BufferSizeInMBs',
                  parameterValue: '3',
                },
                {
                  parameterName: 'BufferIntervalInSeconds',
                  parameterValue: '60',
                },
              ],
            },
          ],
        },
        cloudWatchLoggingOptions: {
          enabled: true,
          logGroupName: firehoseLogGroup.logGroupName,
          logStreamName: 'S3Delivery',
        },
      },
    });

    // ─── CloudWatch Alarms & Dashboard ───────────────────────────────────────
    const alertTopic = new sns.Topic(this, 'AlertTopic', {
      topicName: 'pipeline-alerts',
      displayName: 'Serverless Pipeline Alerts',
    });

    alertTopic.addSubscription(
      new snsSubscriptions.EmailSubscription('venu.martha96@gmail.com')
    );

    const ingestErrorAlarm = new cloudwatch.Alarm(this, 'IngestErrorAlarm', {
      alarmName: 'pipeline-ingest-errors',
      alarmDescription: 'Ingest Lambda errors exceed threshold',
      metric: ingestHandler.metricErrors({
        statistic: 'Sum',
        period: cdk.Duration.minutes(5),
      }),
      threshold: 5,
      evaluationPeriods: 2,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });
    ingestErrorAlarm.addAlarmAction(new cloudwatchActions.SnsAction(alertTopic));

    const streamIteratorAgeAlarm = new cloudwatch.Alarm(this, 'StreamIteratorAgeAlarm', {
      alarmName: 'pipeline-kinesis-iterator-age',
      alarmDescription: 'Kinesis iterator age too high — processing lag detected',
      metric: new cloudwatch.Metric({
        namespace: 'AWS/Kinesis',
        metricName: 'GetRecords.IteratorAgeMilliseconds',
        dimensionsMap: { StreamName: dataStream.streamName },
        statistic: 'Maximum',
        period: cdk.Duration.minutes(5),
      }),
      threshold: 60000,
      evaluationPeriods: 3,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
    });
    streamIteratorAgeAlarm.addAlarmAction(new cloudwatchActions.SnsAction(alertTopic));

    const dashboard = new cloudwatch.Dashboard(this, 'PipelineDashboard', {
      dashboardName: 'ServerlessPipelineDashboard',
    });

    dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Lambda Invocations & Errors',
        left: [ingestHandler.metricInvocations(), ingestHandler.metricErrors()],
        right: [transformHandler.metricInvocations(), transformHandler.metricErrors()],
        width: 12,
      }),
      new cloudwatch.GraphWidget({
        title: 'Kinesis Stream Metrics',
        left: [
          new cloudwatch.Metric({
            namespace: 'AWS/Kinesis',
            metricName: 'IncomingRecords',
            dimensionsMap: { StreamName: dataStream.streamName },
            statistic: 'Sum',
            period: cdk.Duration.minutes(1),
          }),
        ],
        right: [
          new cloudwatch.Metric({
            namespace: 'AWS/Kinesis',
            metricName: 'GetRecords.IteratorAgeMilliseconds',
            dimensionsMap: { StreamName: dataStream.streamName },
            statistic: 'Maximum',
            period: cdk.Duration.minutes(1),
          }),
        ],
        width: 12,
      }),
      new cloudwatch.GraphWidget({
        title: 'DynamoDB Write Capacity',
        left: [
          new cloudwatch.Metric({
            namespace: 'AWS/DynamoDB',
            metricName: 'ConsumedWriteCapacityUnits',
            dimensionsMap: { TableName: eventsTable.tableName },
            statistic: 'Sum',
            period: cdk.Duration.minutes(5),
          }),
        ],
        width: 12,
      })
    );

    // ─── Stack Outputs ───────────────────────────────────────────────────────
    new cdk.CfnOutput(this, 'StreamName', {
      value: dataStream.streamName,
      description: 'Kinesis Data Stream name for ingestion',
      exportName: 'PipelineStreamName',
    });

    new cdk.CfnOutput(this, 'EventsTableName', {
      value: eventsTable.tableName,
      description: 'DynamoDB table for processed events',
      exportName: 'PipelineEventsTable',
    });

    new cdk.CfnOutput(this, 'DeliveryBucketName', {
      value: deliveryBucket.bucketName,
      description: 'S3 bucket for Firehose delivery',
      exportName: 'PipelineDeliveryBucket',
    });

    new cdk.CfnOutput(this, 'DashboardUrl', {
      value: `https://console.aws.amazon.com/cloudwatch/home?region=${this.region}#dashboards:name=ServerlessPipelineDashboard`,
      description: 'CloudWatch Dashboard URL',
    });
  }
}
