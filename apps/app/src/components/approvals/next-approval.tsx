import { HugeiconsIcon } from "@hugeicons/react";
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { approvalsQueryOptions } from "@/hooks/api/use-approvals";
import { approvalViewFilter } from "@/lib/approvals";
import { CheckCircleIcon, ChevronRightIcon } from "@/lib/icons";

/** After an answer: the next approval that waits for the person, so a queue of them is one page after another. */
export function NextApproval({ after }: { after: string }) {
  const { data } = useQuery({
    ...approvalsQueryOptions({ ...approvalViewFilter("waiting"), limit: 20 }),
    throwOnError: false,
  });
  if (!data) {
    return null;
  }

  const next = data.data.find(({ id }) => id !== after);
  if (!next) {
    return (
      <p className="flex items-center gap-2 px-1 text-label text-muted-foreground">
        <HugeiconsIcon
          aria-hidden="true"
          className="size-4 shrink-0"
          icon={CheckCircleIcon}
        />
        Nothing else waits for you.
      </p>
    );
  }
  return (
    <Link
      className="group flex min-w-0 items-center gap-3 rounded-lg border px-4 py-3 transition-colors duration-(--duration-instant) hover:bg-muted/50 focus-visible:outline-focus"
      params={{ id: next.id }}
      to="/app/approvals/$id"
    >
      <span className="flex min-w-0 flex-1 flex-col gap-0.5">
        <span className="type-eyebrow">Next one that waits for you</span>
        <span className="truncate font-medium text-sm" title={next.summary}>
          {next.summary || "No summary"}
        </span>
      </span>
      <HugeiconsIcon
        aria-hidden="true"
        className="size-4 shrink-0 text-muted-foreground transition-transform duration-(--duration-fast) ease-out group-hover:translate-x-0.5"
        icon={ChevronRightIcon}
      />
    </Link>
  );
}
