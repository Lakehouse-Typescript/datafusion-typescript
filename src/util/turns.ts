/* Long computations give timers and other work a turn. */
const SLICE_MS = 12;
let turn = 0;
/** Whether the last turn that other work had is long enough ago. */
export const isDue = (): boolean => performance.now() - turn > SLICE_MS;
/** Gives other work a turn. */
export const pause = (): Promise<void> => new Promise((r) => { setImmediate(() => { turn = performance.now(); r(); }); });
/** The outcome of `p`, or a failure with the signal's reason as soon as that is aborted. */
export function unlessAborted<T>(p: PromiseLike<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    const stop = (): void => { reject(signal.reason as Error); };
    signal.addEventListener('abort', stop, { once: true });
    p.then((v) => { signal.removeEventListener('abort', stop); resolve(v); }, (e: unknown) => { signal.removeEventListener('abort', stop); reject(e as Error); });
    if (signal.aborted) stop();
  });
}
