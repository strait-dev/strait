import { useRouterState } from "@tanstack/react-router";

/**
 * A line on the lower edge of the header while a page loads. It waits before it shows, so a page that is ready does not
 * make it flash, and it fills once instead of looping.
 */
export function LoadingLine() {
  const isLoading = useRouterState({ select: (s) => s.isLoading });

  return (
    <div
      aria-hidden="true"
      className="loading-line pointer-events-none absolute inset-x-0 bottom-0 h-px origin-left bg-foreground/60 rtl:origin-right"
      data-loading={isLoading || undefined}
    />
  );
}
