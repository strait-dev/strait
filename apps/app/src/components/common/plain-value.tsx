import type { ReactNode } from "react";

/** A value of a ConfigRow that is not code. The row sets its value in mono, which is for addresses and IDs. */
export const PlainValue = ({ children }: { children: ReactNode }) => (
  <span className="font-sans">{children}</span>
);
