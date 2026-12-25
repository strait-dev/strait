import { HugeiconsIcon } from "@hugeicons/react";
import type { ReactNode } from "react";
import { ArrowUpRightIcon } from "@/lib/icons";
import { DOCS_URL } from "@/lib/project-links";

type DocsLinkProps = {
  children: ReactNode;
  /** A page of the documentation, as in `/concepts/waits`. */
  path: string;
};

/** A page of the documentation, in a new tab. The text says what the page is about. */
export function DocsLink({ children, path }: DocsLinkProps) {
  return (
    <a
      className="inline-flex items-center gap-1 rounded-sm font-medium text-foreground text-sm underline decoration-border underline-offset-4 transition-colors duration-150 hover:decoration-foreground"
      href={`${DOCS_URL}${path}`}
      rel="noopener noreferrer"
      target="_blank"
    >
      {children}
      <HugeiconsIcon
        aria-hidden="true"
        className="size-3.5 shrink-0 text-muted-foreground"
        icon={ArrowUpRightIcon}
      />
      <span className="sr-only">(opens in a new tab)</span>
    </a>
  );
}
