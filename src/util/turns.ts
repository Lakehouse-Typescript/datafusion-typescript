/* Long computations give timers and other work a turn. */
const SLICE_MS = 12;
let turn = 0;
/** Whether the last turn that other work had is long enough ago. */
export const isDue = (): boolean => performance.now() - turn > SLICE_MS;
/** Gives other work a turn. */
export const pause = (): Promise<void> => new Promise((r) => { setImmediate(() => { turn = performance.now(); r(); }); });
