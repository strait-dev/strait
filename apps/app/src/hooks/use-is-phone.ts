import { useSyncExternalStore } from "react";

/** Below the `sm` width. */
const PHONE = "(width < 40rem)";

const subscribe = (onChange: () => void) => {
  const query = window.matchMedia(PHONE);
  query.addEventListener("change", onChange);
  return () => query.removeEventListener("change", onChange);
};

/** Whether the page is as narrow as a phone. False until the page is in the browser. */
export const useIsPhone = (): boolean =>
  useSyncExternalStore(
    subscribe,
    () => window.matchMedia(PHONE).matches,
    () => false
  );
