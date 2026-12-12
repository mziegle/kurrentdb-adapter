import { createHash } from 'node:crypto';
export function eventId(o, index, ordinal) {
 const h = createHash('sha256').update(`${o.runId}:${o.clientId}:${index}:${ordinal}`).digest('hex');
 return `${h.slice(0,8)}-${h.slice(8,12)}-4${h.slice(13,16)}-a${h.slice(17,20)}-${h.slice(20,32)}`;
}
export function body(o, index, ordinal) {
 return { runId: o.runId, clientId: o.clientId, streamIndex: index, ordinal, padding: 'x'.repeat(o.parameters.payloadBytes - 160) };
}
export function revision(value) {
 if (typeof value === 'bigint' && value >= 0n) return value;
 if (Number.isSafeInteger(value) && value >= 0) return BigInt(value);
 throw new Error('Unsafe revision');
}
export function checkEvent(event, o, stream, ordinal) {
 return !!event && event.streamId === stream.name && revision(event.revision) === BigInt(ordinal) && event.id === eventId(o, stream.index, ordinal) && event.type === 'SoakEvent' && JSON.stringify(event.data) === JSON.stringify(body(o, stream.index, ordinal));
}
export function verifyCount(count, stream) {
 if (count < (stream.observedEnd ?? stream.ackEnd) + 1) return false;
 return count === stream.ackEnd + 1 || count === stream.attemptedEnd + 1;
}
export function verdict(m) {
 if (m.anomalies) return 'FAIL';
 if (!m.complete || !m.verified || !m.reads || !m.ackEvents || (m.burstRequestedEvents ?? 0) !== (m.burstAcknowledgedEvents ?? 0) + (m.burstResolvedEvents ?? 0)) return 'INCOMPLETE';
 if (m.unknown || m.unclassifiedReadErrors || m.errorsOutsideChaos) return 'DEGRADED';
 return 'PASS';
}
