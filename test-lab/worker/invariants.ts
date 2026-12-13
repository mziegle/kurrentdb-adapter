import { createHash } from 'node:crypto';

type EventOptions = {
  runId: string;
  clientId: string;
  parameters: { payloadBytes: number };
};
type Stream = {
  name: string;
  index: number;
  observedEnd?: number;
  ackEnd: number;
  attemptedEnd: number;
};
type RecordedEvent = {
  streamId: string;
  revision: unknown;
  id: string;
  type: string;
  data: unknown;
};
type Outcome = {
  anomalies: number;
  complete: boolean;
  verified: boolean;
  reads: number;
  ackEvents: number;
  burstRequestedEvents?: number;
  burstAcknowledgedEvents?: number;
  burstResolvedEvents?: number;
  unknown: number;
  unclassifiedReadErrors?: number;
  errorsOutsideChaos?: number;
};

export function eventId(o: EventOptions, index: number, ordinal: number) {
  const h = createHash('sha256')
    .update(`${o.runId}:${o.clientId}:${index}:${ordinal}`)
    .digest('hex');

  return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-a${h.slice(17, 20)}-${h.slice(20, 32)}`;
}

export function body(o: EventOptions, index: number, ordinal: number) {
  return {
    runId: o.runId,
    clientId: o.clientId,
    streamIndex: index,
    ordinal,
    padding: 'x'.repeat(o.parameters.payloadBytes - 160),
  };
}

export function revision(value: unknown) {
  if (typeof value === 'bigint' && value >= 0n) {
    return value;
  }

  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }

  throw new Error('Unsafe revision');
}

export function checkEvent(
  event: RecordedEvent | undefined,
  o: EventOptions,
  stream: Stream,
  ordinal: number,
) {
  return (
    !!event &&
    event.streamId === stream.name &&
    revision(event.revision) === BigInt(ordinal) &&
    event.id === eventId(o, stream.index, ordinal) &&
    event.type === 'SoakEvent' &&
    JSON.stringify(event.data) ===
      JSON.stringify(body(o, stream.index, ordinal))
  );
}

export function verifyCount(count: number, stream: Stream) {
  if (count < (stream.observedEnd ?? stream.ackEnd) + 1) {
    return false;
  }

  return count === stream.ackEnd + 1 || count === stream.attemptedEnd + 1;
}

export function verdict(m: Outcome) {
  if (m.anomalies) {
    return 'FAIL';
  }

  if (
    !m.complete ||
    !m.verified ||
    !m.reads ||
    !m.ackEvents ||
    (m.burstRequestedEvents ?? 0) !==
      (m.burstAcknowledgedEvents ?? 0) + (m.burstResolvedEvents ?? 0)
  ) {
    return 'INCOMPLETE';
  }

  if (m.unknown || m.unclassifiedReadErrors || m.errorsOutsideChaos) {
    return 'DEGRADED';
  }

  return 'PASS';
}
