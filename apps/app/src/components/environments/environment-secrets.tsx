import { Button } from "@setluca/ui/components/button";
import { Skeleton } from "@setluca/ui/components/skeleton";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { ConfirmDelete } from "@/components/common/confirm-delete";
import InlineError from "@/components/common/inline-error";
import { RelativeTime } from "@/components/common/relative-time";
import { ResourceGrid } from "@/components/common/resource-grid";
import {
  SecretForm,
  type SecretTarget,
} from "@/components/environments/secret-form";
import { createActionsColumn } from "@/components/tables/shared-columns";
import type { Job, PaginatedResponse } from "@/hooks/api/types";
import { jobsQueryOptions } from "@/hooks/api/use-jobs";
import {
  type Secret,
  secretsQueryOptions,
  useDeleteSecret,
} from "@/hooks/api/use-secrets";
import type { ProjectPermissionFlags } from "@/hooks/auth/use-project-permissions";
import type { AppColumnDef } from "@/hooks/use-app-react-table";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { KeyIcon, PencilEditIcon, TrashIcon } from "@/lib/icons";

/** The most that one page of the API holds. */
const LONGEST_LIST = 100;

/** The secrets of an environment and of the jobs in it, without their values. */
export function EnvironmentSecrets({
  environmentId,
  permissions,
}: {
  environmentId: string;
  permissions: ProjectPermissionFlags;
}) {
  const isHydrated = useIsHydrated();
  const [target, setTarget] = useState<SecretTarget | null>(null);
  const [deleted, setDeleted] = useState<Secret | null>(null);
  const deleteSecret = useDeleteSecret();
  const { data, isError, isPending, refetch } = useQuery({
    ...secretsQueryOptions(environmentId),
    throwOnError: false,
  }) as {
    data: PaginatedResponse<Secret> | undefined;
    isError: boolean;
    isPending: boolean;
    refetch: () => void;
  };
  const { data: jobs } = useQuery({
    ...jobsQueryOptions({ limit: LONGEST_LIST }),
    throwOnError: false,
  }) as { data: PaginatedResponse<Job> | undefined };
  const jobNames = new Map(jobs?.data.map(({ id, name }) => [id, name]));
  // A job in another environment cannot have a secret of this one.
  const jobsHere = (jobs?.data ?? []).filter(
    (job) => !job.environment_id || job.environment_id === environmentId
  );
  const { canWriteEnvironments, canWriteSecrets } = permissions;
  const canChange = (secret: Secret) =>
    canWriteSecrets && (!!secret.job_id || canWriteEnvironments);

  const columns: AppColumnDef<Secret>[] = [
    {
      accessorKey: "secret_key",
      header: "Name",
      cell: ({ row }) => (
        <span className="break-all font-mono text-sm">
          {row.original.secret_key}
        </span>
      ),
    },
    {
      id: "job",
      header: "For",
      cell: ({ row }) => {
        const { job_id: jobId } = row.original;
        return jobId
          ? `Job: ${jobNames.get(jobId) ?? jobId}`
          : "The environment";
      },
    },
    {
      accessorKey: "updated_at",
      header: "Last changed",
      cell: ({ row }) => <RelativeTime value={row.original.updated_at} />,
    },
  ];
  if (canWriteSecrets) {
    columns.push(
      createActionsColumn<Secret>([
        {
          label: "Replace value",
          icon: PencilEditIcon,
          isAvailable: canChange,
          onClick: (row) => setTarget(row.original),
        },
        {
          label: "Delete",
          icon: TrashIcon,
          isAvailable: canChange,
          onClick: (row) => setDeleted(row.original),
          variant: "destructive",
        },
      ])
    );
  }

  return (
    <section aria-label="Secrets">
      <div className="flex items-center justify-between gap-3 pb-3">
        <h2 className="type-section">Secrets</h2>
        {canWriteSecrets && (canWriteEnvironments || jobsHere.length > 0) ? (
          <Button
            disabled={!isHydrated}
            onClick={() => setTarget("new")}
            variant="brand-solid"
          >
            Add secret
          </Button>
        ) : null}
      </div>
      {isPending ? <Skeleton className="h-32 w-full rounded-lg" /> : null}
      {isError ? (
        <InlineError
          message="Unable to load the secrets. Try again."
          onRetry={() => refetch()}
        />
      ) : null}
      {data ? (
        <ResourceGrid
          columns={columns}
          empty={{
            icon: KeyIcon,
            title: "No secrets",
            description:
              "Add one to send it with the calls of a job, or to set the endpoint of this environment.",
          }}
          label="Secrets of the environment"
          rows={data.data}
        />
      ) : null}
      {data?.has_more ? (
        <p className="pt-3 text-muted-foreground text-sm">
          Only the newest {data.data.length} are shown.
        </p>
      ) : null}
      {target ? (
        <SecretForm
          canWriteVariables={canWriteEnvironments}
          environmentId={environmentId}
          jobs={jobsHere}
          onClose={() => setTarget(null)}
          target={target}
        />
      ) : null}
      <ConfirmDelete
        description="The next call goes out without it. The value cannot be brought back."
        onClose={() => setDeleted(null)}
        onConfirm={() => {
          if (deleted) {
            deleteSecret.mutate({ id: deleted.id });
          }
        }}
        open={!!deleted}
        title={`Delete ${deleted?.secret_key ?? "secret"}?`}
      />
    </section>
  );
}
