let evalOk: boolean | null = null;
function canEval(): boolean {
  if (evalOk === null) { try { evalOk = new Function('return 1')() === 1; } catch { evalOk = false; } }
  return evalOk;
}

/**
 * Returns a factory handing out one private copy of `fn` per key, so V8 keeps separate type feedback for each kind of
 * typed array instead of one slow megamorphic loop. `fn` must not reference anything outside its own body.
 * Where dynamic code is forbidden (strict CSP), every key shares `fn` itself.
 */
export function perKey<F extends (...args: never[]) => unknown>(fn: F): (key: string) => F {
  const cache = new Map<string, F>();
  return (key) => {
    let f = cache.get(key);
    if (f === undefined) {
      f = canEval() ? (new Function(`return (${fn.toString()})`)() as F) : fn;
      cache.set(key, f);
    }
    return f;
  };
}

/** Compiles `body` with the given parameter names, or returns `fallback()` where dynamic code is forbidden. */
export function compile<F>(params: string[], body: string, fallback: () => F): F {
  return canEval() ? (new Function(...params, body) as F) : fallback();
}

/** Name of the array class, used as a specialisation key. */
export const cls = (a: { constructor: { name: string } }): string => a.constructor.name;
