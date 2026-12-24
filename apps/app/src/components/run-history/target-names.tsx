import { Link } from "@tanstack/react-router";
import { createContext, type ReactNode, use } from "react";
import { RunTargetLink } from "@/components/runs/run-target";
import type { RunKind, RunSummary } from "@/hooks/api/types";
import { useTargets } from "@/hooks/api/use-targets";

const NamesContext = createContext<ReadonlyMap<string, string>>(new Map());

type TargetNamesProps = {
  children: ReactNode;
  /** The kinds on the page. Each is one read, which the pages of that kind share. */
  kinds: RunKind[];
};

/** Knows the names of what ran, which a run itself does not carry. */
export function TargetNames({ children, kinds }: TargetNamesProps) {
  const targets = useTargets(kinds);
  const names = new Map(
    Object.values(targets)
      .flat()
      .map(({ id, name }) => [id, name])
  );
  return <NamesContext value={names}>{children}</NamesContext>;
}

const TARGET_PAGES = {
  job: "/app/jobs/$id",
  pipeline: "/app/pipelines/$id",
  workflow: "/app/workflows/$id",
} as const satisfies Record<RunKind, string>;

/** What ran, by its name. By the end of its id until the name is known. */
export function NamedTargetLink({ run }: { run: Pick<RunSummary, "target"> }) {
  const { id, kind } = run.target;
  const name = use(NamesContext).get(id);
  if (!name) {
    return <RunTargetLink run={run} />;
  }
  return (
    <Link
      className="block max-w-56 truncate hover:underline"
      params={{ id }}
      title={name}
      to={TARGET_PAGES[kind]}
    >
      {name}
    </Link>
  );
}
