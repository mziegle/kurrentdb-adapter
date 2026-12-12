export function aggregate(statuses, runId, expected = ['client-1', 'client-2', 'client-3', 'client-4', 'client-5', 'client-6']) {
 const workers = expected.map(clientId => {
  const matches = statuses.filter(s => s.clientId === clientId && s.runId === runId);
  return matches.length === 1 ? matches[0] : { clientId, runId, result: null };
 });
 let verdict = 'PASS';
 if (workers.some(s => s.result?.verdict === 'FAIL' || s.result?.anomalies > 0)) verdict = 'FAIL';
 else if (workers.some(s => s.state !== 'idle' || !s.result?.verified || !['PASS', 'DEGRADED'].includes(s.result?.verdict))) verdict = 'INCOMPLETE';
 else if (workers.some(s => s.result.unknown > 0 || s.result.verdict === 'DEGRADED')) verdict = 'DEGRADED';
 return { runId, verdict, workers };
}
