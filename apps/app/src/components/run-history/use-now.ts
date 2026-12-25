import { useSyncExternalStore } from "react";

const TICK_MS = 1000;

const listeners = new Set<() => void>();
let now = Date.now();
let timer: ReturnType<typeof setInterval> | undefined;

/** One clock for every running time on the page, so that they all tick together. */
function subscribe(listener: () => void) {
  listeners.add(listener);
  if (timer === undefined) {
    now = Date.now();
    timer = setInterval(() => {
      now = Date.now();
      for (const notify of listeners) {
        notify();
      }
    }, TICK_MS);
  }
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) {
      clearInterval(timer);
      timer = undefined;
    }
  };
}

const idle = () => () => undefined;
const getNow = () => now;
/** Nothing ticks on the server, where the module outlives many requests. */
const getServerNow = import.meta.env.SSR ? Date.now : getNow;

/** The time of the last tick. It only moves while `ticking`. */
export const useNow = (ticking: boolean): number =>
  useSyncExternalStore(ticking ? subscribe : idle, getNow, getServerNow);
