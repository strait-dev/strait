/**
 * How long the browser uses a session that it has just read. Pointing at a link
 * and clicking it are one visit, and so are a few links pointed at in a row.
 */
const REUSE_MS = 10_000;

type Reading<T> = { answer: Promise<T | null>; until: number };

/** Wraps a read of the session so that reads close together share one answer. */
export function reuseSession<T>(read: () => Promise<T | null>) {
  let recent: Reading<T> | undefined;

  return {
    read: (): Promise<T | null> => {
      // The server answers many people, so there each read is its own.
      if (typeof window === "undefined") {
        return read();
      }
      if (recent && Date.now() < recent.until) {
        return recent.answer;
      }
      const reading = { answer: read(), until: Date.now() + REUSE_MS };
      recent = reading;
      const drop = () => {
        if (recent === reading) {
          recent = undefined;
        }
      };
      // Only a person who is signed in is remembered.
      reading.answer.then((session) => session ?? drop(), drop);
      return reading.answer;
    },
    /** The next read asks the server. Call it when the session may have changed. */
    forget: (): void => {
      recent = undefined;
    },
  };
}
