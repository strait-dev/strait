import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import { cn } from "@setluca/ui/utils";
import { type ReactNode, useState } from "react";
import { DocsLink } from "@/components/common/docs-link";
import { PageHeading } from "@/components/common/page-heading";
import { useOrganizationRole } from "@/hooks/auth/use-permissions";
import { CheckIcon, PlusIcon } from "@/lib/icons";
import type { AuthUser } from "@/routes/__root";
import CreateProjectDialog from "../project/create-project-dialog";

type Props = {
  user: AuthUser;
};

const INSTALLS = [
  { value: "npm", label: "npm", install: "npm install @strait/ts zod" },
  { value: "bun", label: "Bun", install: "bun add @strait/ts zod" },
  { value: "pnpm", label: "pnpm", install: "pnpm add @strait/ts zod" },
] as const;

const JOB_CODE = `import { defineJob, serve } from "@strait/ts";
import { z } from "zod";

const summarize = defineJob(
  {
    slug: "summarize",
    name: "Summarize",
    input: z.object({ text: z.string() }),
  },
  async (input) => ({ summary: input.text.slice(0, 80) })
);

export const POST = serve({ jobs: [summarize] });`;

const SYNC_COMMANDS = `brew install strait-dev/tap/strait
strait login
strait sync --url https://your-app.example.com/api/strait --env production`;

type StepProps = {
  children: ReactNode;
  description: ReactNode;
  state: "done" | "next" | "later";
  step: number;
  title: string;
};

const MARKERS = {
  done: "border-transparent bg-success/15 text-success",
  next: "border-transparent bg-foreground text-background",
  later: "bg-background text-muted-foreground",
} as const;

/** One step on the line that joins them. The marker says which one is next. */
const Step = ({ children, description, state, step, title }: StepProps) => (
  <li
    aria-current={state === "next" ? "step" : undefined}
    className="group relative grid grid-cols-[1.75rem_minmax(0,1fr)] gap-x-4 pb-10 last:pb-0"
  >
    <span
      aria-hidden="true"
      className="absolute start-3.5 top-9 bottom-2 w-px -translate-x-1/2 bg-border group-last:hidden"
    />
    <span
      className={cn(
        "flex size-7 items-center justify-center rounded-full border font-medium text-xs tabular-nums",
        MARKERS[state]
      )}
    >
      {state === "done" ? (
        <HugeiconsIcon aria-hidden="true" icon={CheckIcon} size={14} />
      ) : (
        <span aria-hidden="true">{step}</span>
      )}
      <span className="sr-only">
        {state === "done" ? `Step ${step}, done` : `Step ${step}`}
      </span>
    </span>
    <div className="flex min-w-0 flex-col gap-3 pt-0.5">
      <div className="flex flex-col gap-1">
        <h2 className="type-section">{title}</h2>
        <p className="max-w-prose text-pretty text-muted-foreground text-sm leading-normal">
          {description}
        </p>
      </div>
      {children}
    </div>
  </li>
);

const GUIDES = [
  {
    path: "/concepts/durable-workflows",
    title: "Write a workflow",
    description:
      "Durable functions that wait, retry and pick up where they stopped.",
  },
  {
    path: "/concepts/pipelines",
    title: "Join jobs in a pipeline",
    description: "A fixed graph of steps, with approvals between them.",
  },
  {
    path: "/guides/private-workers",
    title: "Run on your own workers",
    description: "For code that no public address can reach.",
  },
] as const;

const projectText = (hasProject: boolean, mayCreate: boolean) => {
  if (hasProject) {
    return "Your project is open. It holds your jobs, pipelines and workflows.";
  }
  return mayCreate
    ? "A project holds your jobs, pipelines and workflows, with their runs and their keys."
    : "A project holds your jobs, pipelines and workflows. Ask an owner or admin of your organization for a role in one.";
};

export const GettingStarted = ({ user }: Props) => {
  const [createOpen, setCreateOpen] = useState(false);
  const organizationId = user.defaultOrganizationId;
  const hasProject = !!user.activeProjectId;
  const { role, isAdmin: canCreateProject } = useOrganizationRole(
    organizationId,
    user.id
  );

  return (
    <div className="grid min-w-0 gap-x-16 gap-y-10 xl:grid-cols-[minmax(0,44rem)_minmax(0,18rem)]">
      <div className="flex min-w-0 flex-col gap-8">
        <PageHeading
          description="Four steps, from an empty project to a job of yours that Strait runs, retries and records."
          title="Get your first job running"
        />
        <ol className="flex flex-col">
          <Step
            description={projectText(hasProject, canCreateProject || !role)}
            state={hasProject ? "done" : "next"}
            step={1}
            title="Create a project"
          >
            {canCreateProject && !hasProject ? (
              <div>
                <Button
                  onClick={() => setCreateOpen(true)}
                  variant="brand-solid"
                >
                  <HugeiconsIcon className="size-4" icon={PlusIcon} />
                  Create project
                </Button>
              </div>
            ) : null}
          </Step>

          <Step
            description="Add it to the app that holds your code. In another language, call the REST API."
            state={hasProject ? "next" : "later"}
            step={2}
            title="Install the TypeScript SDK"
          >
            <Tabs defaultValue="npm">
              <TabsList>
                {INSTALLS.map((tab) => (
                  <TabsTrigger key={tab.value} value={tab.value}>
                    {tab.label}
                  </TabsTrigger>
                ))}
              </TabsList>
              {INSTALLS.map((tab) => (
                <TabsContent key={tab.value} value={tab.value}>
                  <CodeBlock code={tab.install} language="bash" />
                </TabsContent>
              ))}
            </Tabs>
            <DocsLink path="/sdks/other-languages">
              Use another language
            </DocsLink>
          </Step>

          <Step
            description={
              <>
                Strait calls your app at this route. In Next.js it is{" "}
                <code className="type-id">app/api/strait/route.ts</code>. Set{" "}
                <code className="type-id">STRAIT_SIGNING_SECRET</code> where
                your app runs, to a secret of 32 characters or more.
              </>
            }
            state="later"
            step={3}
            title="Write a job and serve it"
          >
            <CodeBlock code={JOB_CODE} language="ts" />
          </Step>

          <Step
            description="A sync tells Strait which code is live. The first one also needs the signing secret."
            state="later"
            step={4}
            title="Deploy your app and sync it"
          >
            <CodeBlock code={SYNC_COMMANDS} language="bash" />
            <DocsLink path="/guides/sync-endpoint">How a sync works</DocsLink>
          </Step>
        </ol>
      </div>

      <aside
        aria-labelledby="after-the-first-job"
        className="flex flex-col gap-4 xl:sticky xl:top-8 xl:self-start xl:pt-2"
      >
        <h2 className="type-eyebrow" id="after-the-first-job">
          After the first job
        </h2>
        <ul className="grid gap-5 sm:grid-cols-3 xl:grid-cols-1">
          {GUIDES.map((guide) => (
            <li className="flex flex-col items-start gap-1" key={guide.path}>
              <DocsLink path={guide.path}>{guide.title}</DocsLink>
              <p className="text-pretty text-muted-foreground text-sm leading-normal">
                {guide.description}
              </p>
            </li>
          ))}
        </ul>
      </aside>

      {organizationId && canCreateProject ? (
        <CreateProjectDialog
          onOpenChange={setCreateOpen}
          open={createOpen}
          organizationId={organizationId}
        />
      ) : null}
    </div>
  );
};
