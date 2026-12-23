/* The program of a worker thread. */
import { type MessagePort, parentPort, workerData } from 'node:worker_threads';
import { type Job, WorkerQuery } from './job.ts';
import type { Ended, Envelope, Order, Refused } from './pool.ts';
import { packError } from './ship.ts';

const { me } = workerData as { readonly me: number }, main = parentPort!;
const peers: MessagePort[] = [];
const queries = new Map<number, WorkerQuery>();
/** Messages about queries that this worker has not been told of yet, though others have. */
const early = new Map<number, (readonly [from: number, m: Envelope])[]>();
let last = 0;

function tell(from: number, e: Envelope): void {
  const q = queries.get(e.q);
  if (q !== undefined) q.handle(from, e.m);
  else if (e.q > last) { const all = early.get(e.q); if (all === undefined) early.set(e.q, [[from, e]]); else all.push([from, e]); }
}
function start(q: number, job: Job): void {
  last = q;
  const waiting = early.get(q) ?? [];
  early.delete(q);
  try {
    queries.set(q, new WorkerQuery(job, me, (to, m, block) => { (to === job.threads - 1 ? main : peers[to]!).postMessage({ k: 'tell', q, m } satisfies Envelope, block === null || block instanceof SharedArrayBuffer ? [] : [block]); }));
  } catch (e) { main.postMessage({ k: 'refused', q, e: packError(e) } satisfies Refused); return; }
  for (const [from, e] of waiting) tell(from, e);
}
main.on('message', (m: Order | Envelope) => {
  switch (m.k) {
    case 'peer': peers[m.peer] = m.port; m.port.on('message', (e: Envelope) => { tell(m.peer, e); }); return;
    case 'start': start(m.q, m.job as Job); return;
    case 'tell': { const q = queries.get(m.q); q?.handle(q.link.threads - 1, m.m); return; }
    case 'stop': {
      const report = queries.get(m.q)?.end() ?? null;
      queries.delete(m.q);
      main.postMessage({ k: 'ended', q: m.q, report } satisfies Ended);
    }
  }
});
