import { LazyMotion, MotionConfig } from "motion/react";
import type { ReactNode } from "react";
import { SPRING } from "@/lib/motion";

// Loaded after the page is in the browser, so motion never delays the first paint.
const loadFeatures = () =>
  import("@/lib/motion-features").then(({ domMax }) => domMax);

/**
 * Lets the app use the `m` components of `motion/react-m`. A person who asks for reduced motion gets no movement:
 * `reducedMotion="user"` turns off transforms and layout moves and keeps fades.
 */
export function MotionProvider({ children }: { children: ReactNode }) {
  return (
    <LazyMotion features={loadFeatures} strict>
      <MotionConfig reducedMotion="user" transition={SPRING.move}>
        {children}
      </MotionConfig>
    </LazyMotion>
  );
}
