import {
  FirehoseTransformationEvent,
  FirehoseTransformationResult,
  FirehoseTransformationResultRecord,
} from 'aws-lambda';

type ProcessingStatus = 'Ok' | 'Dropped' | 'ProcessingFailed';

interface RawEvent {
  eventId?: string;
  source?: string;
  eventType?: string;
  payload?: Record<string, unknown>;
  timestamp?: string;
  schemaVersion?: string;
}

interface TransformedEvent extends RawEvent {
  _processedAt: string;
  _version: string;
  _partitionKey: string;
}

function transformRecord(raw: RawEvent): TransformedEvent {
  const now = new Date().toISOString();
  const date = now.substring(0, 10); // YYYY-MM-DD

  return {
    ...raw,
    _processedAt: now,
    _version: '1.0',
    _partitionKey: `${raw.source ?? 'unknown'}#${date}`,
    // Normalize field names for analytics
    eventId: raw.eventId,
    source: raw.source?.toLowerCase().replace(/\s+/g, '_'),
    eventType: raw.eventType?.toLowerCase(),
  };
}

export const handler = async (
  event: FirehoseTransformationEvent
): Promise<FirehoseTransformationResult> => {
  const output: FirehoseTransformationResultRecord[] = event.records.map((record) => {
    try {
      const decoded = Buffer.from(record.data, 'base64').toString('utf-8');
      const raw: RawEvent = JSON.parse(decoded);

      // Drop records missing required fields
      if (!raw.eventId || !raw.source) {
        console.warn(JSON.stringify({
          level: 'WARN',
          message: 'Dropping record missing required fields',
          recordId: record.recordId,
        }));
        return {
          recordId: record.recordId,
          result: 'Dropped' as ProcessingStatus,
          data: record.data,
        };
      }

      const transformed = transformRecord(raw);
      const encoded = Buffer.from(JSON.stringify(transformed) + '\n').toString('base64');

      return {
        recordId: record.recordId,
        result: 'Ok' as ProcessingStatus,
        data: encoded,
      };
    } catch (err) {
      console.error(JSON.stringify({
        level: 'ERROR',
        message: 'Transform failed',
        recordId: record.recordId,
        error: (err as Error).message,
      }));
      return {
        recordId: record.recordId,
        result: 'ProcessingFailed' as ProcessingStatus,
        data: record.data,
      };
    }
  });

  const summary = output.reduce(
    (acc, r) => {
      acc[r.result as ProcessingStatus] = (acc[r.result as ProcessingStatus] ?? 0) + 1;
      return acc;
    },
    {} as Record<ProcessingStatus, number>
  );

  console.info(JSON.stringify({
    level: 'INFO',
    message: 'Transform batch complete',
    summary,
    totalRecords: output.length,
  }));

  return { records: output };
};
