import type { ReactNode } from "react";
import { useEffect, useRef } from "react";

/** Where the keyboard and the "Skip to content" link land. */
export const CONTENT_ID = "content";

const ENTER_MS = 180;
const RISE = [
  { opacity: 0, transform: "translateY(6px)" },
  { opacity: 1, transform: "none" },
];
const FADE = [{ opacity: 0 }, { opacity: 1 }];

const isSkeleton = (node: Node) =>
  node instanceof Element && node.matches("[data-page-skeleton]");

const enter = (node: Node) => {
  if (!(node instanceof HTMLElement && node.isConnected)) {
    return;
  }
  const isReduced = globalThis.matchMedia(
    "(prefers-reduced-motion: reduce)"
  ).matches;
  node.animate(isReduced ? FADE : RISE, {
    duration: ENTER_MS,
    easing: "cubic-bezier(0.23, 1, 0.32, 1)",
  });
};

/**
 * Holds the page and lets the next one rise into place. The page is already there and takes clicks while it moves, so
 * this never delays anything. The first page of a visit does not move, and neither does one that takes the place of its
 * own skeleton.
 */
export function PageFrame({ children }: { children: ReactNode }) {
  const frame = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const element = frame.current;
    if (!element) {
      return;
    }
    const observer = new MutationObserver((records) => {
      const left = records.flatMap(({ removedNodes }) => [...removedNodes]);
      if (!left.some(isSkeleton)) {
        const arrived = records.flatMap(({ addedNodes }) => [...addedNodes]);
        arrived.forEach(enter);
      }
    });
    observer.observe(element, { childList: true });
    return () => observer.disconnect();
  }, []);

  return (
    <div
      className="flex min-w-0 flex-1 scroll-mt-14 flex-col outline-none"
      id={CONTENT_ID}
      ref={frame}
      tabIndex={-1}
    >
      {children}
    </div>
  );
}
