import { KinesisStreamEvent, KinesisStreamBatchResponse, KinesisStreamRecord } from 'aws-lambda';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, PutCommand, BatchWriteCommand } from '@aws-sdk/lib-dynamodb';
import { randomUUID } from 'crypto';

const client = new DynamoDBClient({ region: process.env.AWS_REGION });
const ddb = DynamoDBDocumentClient.from(client, {
  marshallOptions: { removeUndefinedValues: true },
});

const TABLE_NAME = process.env.TABLE_NAME!;
const LOG_LEVEL = process.env.LOG_LEVEL ?? 'INFO';
const TTL_DAYS = 30;

interface PipelineEvent {
  eventId: string;
  source: string;
  eventType: string;
  payload: Record<string, unknown>;
  rawTimestamp: string;
  timestamp: string;
  ttl: number;
  schemaVersion: string;
  metadata: {
    kinesisSequenceNumber: string;
    kinesisPartitionKey: string;
    processingTimestamp: string;
  };
}

function log(level: string, message: string, data?: unknown): void {
  if (LOG_LEVEL === 'DEBUG' || level !== 'DEBUG') {
    console[level.toLowerCase() as 'info' | 'error' | 'debug']?.(
      JSON.stringify({ level, message, data, timestamp: new Date().toISOString() })
    );
  }
}

function decodeRecord(record: KinesisStreamRecord): unknown {
  const decoded = Buffer.from(record.kinesis.data, 'base64').toString('utf-8');
  return JSON.parse(decoded);
}

function buildPipelineEvent(
  raw: Record<string, unknown>,
  kinesisRecord: KinesisStreamRecord
): PipelineEvent {
  const now = new Date();
  const ttl = Math.floor(now.getTime() / 1000) + TTL_DAYS * 86400;

  return {
    eventId: (raw.eventId as string) ?? randomUUID(),
    source: (raw.source as string) ?? 'unknown',
    eventType: (raw.eventType as string) ?? 'generic',
    payload: (raw.payload as Record<string, unknown>) ?? raw,
    rawTimestamp: (raw.timestamp as string) ?? now.toISOString(),
    timestamp: now.toISOString(),
    ttl,
    schemaVersion: '1.0',
    metadata: {
      kinesisSequenceNumber: kinesisRecord.kinesis.sequenceNumber,
      kinesisPartitionKey: kinesisRecord.kinesis.partitionKey,
      processingTimestamp: now.toISOString(),
    },
  };
}

async function writeBatch(events: PipelineEvent[]): Promise<string[]> {
  const failedIds: string[] = [];
  const chunks = chunkArray(events, 25);

  for (const chunk of chunks) {
    const writeRequests = chunk.map((event) => ({
      PutRequest: { Item: event },
    }));

    const result = await ddb.send(
      new BatchWriteCommand({
        RequestItems: { [TABLE_NAME]: writeRequests },
      })
    );

    const unprocessed = result.UnprocessedItems?.[TABLE_NAME];
    if (unprocessed && unprocessed.length > 0) {
      log('WARN', 'Unprocessed items detected', { count: unprocessed.length });
      // In production, implement exponential back-off retry for unprocessed items
      unprocessed.forEach((req) => {
        const item = req.PutRequest?.Item as PipelineEvent | undefined;
        if (item?.eventId) failedIds.push(item.eventId);
      });
    }
  }

  return failedIds;
}

function chunkArray<T>(arr: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let i = 0; i < arr.length; i += size) {
    chunks.push(arr.slice(i, i + size));
  }
  return chunks;
}

export const handler = async (
  event: KinesisStreamEvent
): Promise<KinesisStreamBatchResponse> => {
  const failedItemSequenceNumbers: { itemIdentifier: string }[] = [];

  log('INFO', 'Processing batch', {
    recordCount: event.Records.length,
    shardId: event.Records[0]?.eventSourceARN,
  });

  const validEvents: PipelineEvent[] = [];

  for (const record of event.Records) {
    try {
      const raw = decodeRecord(record) as Record<string, unknown>;
      const pipelineEvent = buildPipelineEvent(raw, record);
      validEvents.push(pipelineEvent);
      log('DEBUG', 'Decoded record', { eventId: pipelineEvent.eventId });
    } catch (err) {
      log('ERROR', 'Failed to decode record', {
        sequenceNumber: record.kinesis.sequenceNumber,
        error: (err as Error).message,
      });
      failedItemSequenceNumbers.push({ itemIdentifier: record.kinesis.sequenceNumber });
    }
  }

  if (validEvents.length > 0) {
    const failedIds = await writeBatch(validEvents);
    if (failedIds.length > 0) {
      const failedRecords = event.Records.filter((r) =>
        failedIds.some((id) => {
          try {
            const raw = decodeRecord(r) as Record<string, unknown>;
            return raw.eventId === id;
          } catch {
            return false;
          }
        })
      );
      failedItemSequenceNumbers.push(
        ...failedRecords.map((r) => ({ itemIdentifier: r.kinesis.sequenceNumber }))
      );
    }
  }

  log('INFO', 'Batch processing complete', {
    total: event.Records.length,
    successful: event.Records.length - failedItemSequenceNumbers.length,
    failed: failedItemSequenceNumbers.length,
  });

  return { batchItemFailures: failedItemSequenceNumbers };
};
