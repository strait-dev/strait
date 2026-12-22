import { HugeiconsIcon } from "@hugeicons/react";
import { Badge } from "@setluca/ui/components/badge";
import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { CodeBlock } from "@setluca/ui/components/code-block";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@setluca/ui/components/tabs";
import { useState } from "react";
import { useOrganizationRole } from "@/hooks/auth/use-permissions";
import { ArrowUpRightIcon, CheckCircleIcon, PlusIcon } from "@/lib/icons";
import { DOCS_URL } from "@/lib/project-links";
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
  { slug: "summarize", name: "Summarize", input: z.object({ text: z.string() }) },
  async (input) => ({ summary: input.text.slice(0, 80) })
);

export const POST = serve({ jobs: [summarize] });`;

const SYNC_COMMANDS = `brew install strait-dev/tap/strait
strait login
strait sync --url https://your-app.example.com/api/strait --env production`;

const StepHeader = ({
  children,
  completed,
  step,
}: {
  children: string;
  completed?: boolean;
  step: number;
}) => (
  <CardHeader className="pb-2">
    <div className="flex items-center gap-3">
      <Badge
        radius="pill"
        size="lg"
        variant={completed ? "success-light" : "secondary-outline"}
      >
        {completed ? <HugeiconsIcon icon={CheckCircleIcon} size={14} /> : step}
      </Badge>
      <CardTitle>{children}</CardTitle>
    </div>
  </CardHeader>
);

const DocsLink = ({ path, children }: { path: string; children: string }) => (
  <a
    className="text-foreground underline underline-offset-4"
    href={`${DOCS_URL}${path}`}
    rel="noopener noreferrer"
    target="_blank"
  >
    {children}
  </a>
);

export const GettingStarted = ({ user }: Props) => {
  const [createOpen, setCreateOpen] = useState(false);
  const organizationId = user.defaultOrganizationId;
  const hasProject = !!user.activeProjectId;
  const { role, isAdmin: canCreateProject } = useOrganizationRole(
    organizationId,
    user.id
  );

  return (
    <div className="mx-auto w-full min-w-0 max-w-3xl space-y-6">
      <div>
        <h1 className="text-balance text-h4">Get started</h1>
        <p className="mt-1 text-muted-foreground">
          Follow these steps to set up your first job.
        </p>
      </div>

      <div className="space-y-4">
        <Card>
          <StepHeader completed={hasProject} step={1}>
            Create a project
          </StepHeader>
          <CardContent className="pl-6 sm:pl-14">
            <p className="text-muted-foreground text-sm">
              {role && !(canCreateProject || hasProject)
                ? "Projects hold your jobs, pipelines and workflows. Ask an owner or admin of your organization for a role in one."
                : "Projects hold your jobs, pipelines and workflows."}
            </p>
            {canCreateProject && !hasProject ? (
              <div className="mt-3">
                <Button
                  onClick={() => setCreateOpen(true)}
                  variant="brand-solid"
                >
                  <HugeiconsIcon className="size-4" icon={PlusIcon} />
                  Create project
                </Button>
              </div>
            ) : null}
          </CardContent>
        </Card>

        <Card>
          <StepHeader step={2}>Install the TypeScript SDK</StepHeader>
          <CardContent className="pl-6 sm:pl-14">
            <p className="text-muted-foreground text-sm">
              Add it to your app. In{" "}
              <DocsLink path="/sdks/other-languages">another language</DocsLink>
              , call the REST API.
            </p>
            <Tabs className="mt-3" defaultValue="npm">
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
          </CardContent>
        </Card>

        <Card>
          <StepHeader step={3}>Write a job and serve it</StepHeader>
          <CardContent className="flex flex-col gap-3 pl-6 sm:pl-14">
            <p className="text-muted-foreground text-sm">
              Strait calls your app at this route. In Next.js it is{" "}
              <code className="font-mono">app/api/strait/route.ts</code>. Set{" "}
              <code className="font-mono">STRAIT_SIGNING_SECRET</code> where
              your app runs, to a secret of 32 characters or more.
            </p>
            <CodeBlock code={JOB_CODE} language="ts" />
          </CardContent>
        </Card>

        <Card>
          <StepHeader step={4}>Deploy your app and sync it</StepHeader>
          <CardContent className="flex flex-col gap-3 pl-6 sm:pl-14">
            <p className="text-muted-foreground text-sm">
              A sync tells Strait which code is live. The first one also needs
              the signing secret:{" "}
              <DocsLink path="/guides/sync-endpoint">how a sync works</DocsLink>
              .
            </p>
            <CodeBlock code={SYNC_COMMANDS} language="bash" />
          </CardContent>
        </Card>
      </div>

      {/* Docs link */}
      <div className="flex justify-center pb-4">
        <a href={DOCS_URL} rel="noopener noreferrer" target="_blank">
          <Button variant="outline">
            Read the full documentation
            <HugeiconsIcon className="size-4" icon={ArrowUpRightIcon} />
          </Button>
        </a>
      </div>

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
