import {
  Alert,
  AlertDescription,
  AlertTitle,
} from "@setluca/ui/components/alert";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import { CopyButton } from "@setluca/ui/components/copy-button";
import {
  DescriptionDetails,
  DescriptionList,
  DescriptionTerm,
} from "@setluca/ui/components/description-list";
import { Shell } from "@setluca/ui/components/shell";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
import { useEffect, useRef } from "react";
import ApprovalOutcome from "@/components/approvals/approval-outcome";
import { ApprovalStatusBadge } from "@/components/approvals/approval-status";
import DecideForm from "@/components/approvals/decide-form";
import { NextApproval } from "@/components/approvals/next-approval";
import DetailPageSkeleton from "@/components/common/detail-page-skeleton";
import EntityNotFound from "@/components/common/entity-not-found";
import ErrorComponent from "@/components/common/error-component";
import InlineError from "@/components/common/inline-error";
import { PageHeading } from "@/components/common/page-heading";
import { RelativeTime } from "@/components/common/relative-time";
import { usePageEvent } from "@/hooks/analytics/use-page-event";
import type { Approval } from "@/hooks/api/types";
import {
  approvalQueryOptions,
  approvalRolesQueryOptions,
  useApprovalNames,
  useDecideApproval,
} from "@/hooks/api/use-approvals";
import { membersQueryOptions } from "@/hooks/auth/use-member";
import { apiErrorStatus } from "@/lib/api-error-status";
import { type ApprovalNames, approverLabel, isWaiting } from "@/lib/approvals";
import {
  isMissingEntityError,
  loadEntityOrNotFound,
} from "@/lib/missing-entity";
import { idParams } from "@/lib/public-id";
import { shortRunId } from "@/lib/run-id";
import { seo } from "@/lib/seo";
import type { AppRouteContext } from "@/routes/app/layout";

const ApprovalNotFound = () => (
  <Shell>
    <EntityNotFound
      backLabel="Back to approvals"
      backTo="/app/approvals"
      entity="Approval"
    />
  </Shell>
);

export const Route = createFileRoute("/app/approvals/$id")({
  params: idParams("apr"),
  loader: async ({ context, params }) => {
    const { session } = context as AppRouteContext;
    const organizationId = session.user.defaultOrganizationId;
    await loadEntityOrNotFound(
      "apr",
      params.id,
      () =>
        context.queryClient.ensureQueryData(approvalQueryOptions(params.id)),
      // The page shows ids when these fail, so their errors stay in the query.
      () => context.queryClient.prefetchQuery(approvalRolesQueryOptions()),
      async () =>
        organizationId
          ? context.queryClient.prefetchQuery(
              membersQueryOptions({ organizationId })
            )
          : undefined
    );
    return { session };
  },
  head: () => ({ meta: seo({ title: "Approval" }) }),
  // The page links to the next approval, which starts with an empty form.
  remountDeps: ({ params }) => params,
  pendingComponent: DetailPageSkeleton,
  errorComponent: ErrorComponent,
  // Inline: the route splitter cannot export a component the page also uses.
  notFoundComponent: () => <ApprovalNotFound />,
  component: ApprovalPage,
});

/** What to tell somebody whose answer was refused. */
const refusal = (error: unknown) => {
  switch (apiErrorStatus(error)) {
    case 403:
    case 404:
      return "You may not answer this approval any more. Your answer was not saved.";
    case 409:
      return "Somebody answered first, or the time ran out. Your answer was not saved.";
    case 429:
      return "Too many answers in a short time. Wait a minute and send it again.";
    default:
      return "Your answer was not saved. Try again.";
  }
};

function ApprovalPage() {
  const { id } = Route.useParams();
  const { session } = Route.useLoaderData();
  usePageEvent("approval_detail_viewed", { approval_id: id });
  const {
    data: approval,
    error: loadError,
    refetch,
  } = useQuery({ ...approvalQueryOptions(id), throwOnError: false });
  const names = useApprovalNames(session.user.defaultOrganizationId);
  const decide = useDecideApproval(id);
  const answerRef = useRef<HTMLDivElement>(null);

  const waiting = !!approval && isWaiting(approval);
  const wasWaiting = useRef(waiting);
  useEffect(() => {
    // The form leaves the page when the approval ends, and focus with it.
    const formLeft = wasWaiting.current && !waiting;
    wasWaiting.current = waiting;
    if (formLeft && document.activeElement === document.body) {
      answerRef.current?.focus();
    }
  }, [waiting]);

  if (!approval || isMissingEntityError(loadError)) {
    return <ApprovalNotFound />;
  }

  const refused = decide.error ? refusal(decide.error) : undefined;

  return (
    <Shell>
      <PageHeading
        badge={<ApprovalStatusBadge approval={approval} />}
        description={
          <>
            Asked <RelativeTime value={approval.requested_at} />
            {waiting && approval.expires_at ? (
              <>
                {" · expires "}
                <RelativeTime value={approval.expires_at} />
              </>
            ) : null}
          </>
        }
        title={approval.summary || "Approval"}
      />

      {loadError ? (
        <InlineError
          message="Unable to refresh this approval. Try again."
          onRetry={() => refetch()}
        />
      ) : null}

      <div className="grid items-start gap-4 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)] lg:gap-6">
        <section
          aria-label="Answer"
          className="flex flex-col gap-3 rounded-lg outline-none focus-visible:outline-focus"
          ref={answerRef}
          tabIndex={-1}
        >
          {waiting ? (
            <WaitingApproval
              approval={approval}
              decide={decide}
              names={names}
              refused={refused}
            />
          ) : (
            <>
              {refused ? (
                <Alert variant="destructive">
                  <AlertDescription>{refused}</AlertDescription>
                </Alert>
              ) : null}
              <ApprovalOutcome
                approval={approval}
                names={names}
                userId={session.user.id}
              />
              <NextApproval after={approval.id} />
            </>
          )}
        </section>
        <ApprovalDetails approval={approval} names={names} />
      </div>
    </Shell>
  );
}

type WaitingApprovalProps = {
  approval: Approval;
  decide: ReturnType<typeof useDecideApproval>;
  names: ApprovalNames;
  refused?: string;
};

function WaitingApproval({
  approval,
  decide,
  names,
  refused,
}: WaitingApprovalProps) {
  if (!approval.can_reject) {
    return (
      <Alert>
        <AlertTitle>Waiting for somebody else</AlertTitle>
        <AlertDescription className="break-words">
          {refused ? <p>{refused}</p> : null}
          <p>
            These can answer:{" "}
            {(approval.approvers ?? [])
              .map((approver) => approverLabel(approver, names))
              .join(", ")}
            .
          </p>
        </AlertDescription>
      </Alert>
    );
  }
  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>This waits for you</CardTitle>
      </CardHeader>
      <CardContent>
        <DecideForm
          approval={approval}
          error={refused}
          isPending={decide.isPending}
          key={approval.id}
          onAnswer={decide.mutate}
        />
      </CardContent>
    </Card>
  );
}

function ApprovalDetails({
  approval,
  names,
}: {
  approval: Approval;
  names: ApprovalNames;
}) {
  const person = (id: string) => names.people.get(id) ?? id;
  const people = (approvers: string[] | null | undefined) =>
    (approvers ?? []).map((approver) => (
      <span className="block" key={approver}>
        {approverLabel(approver, names)}
      </span>
    ));

  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>Details</CardTitle>
      </CardHeader>
      <CardContent className="break-words">
        <DescriptionList orientation="horizontal" size="sm">
          {approval.requested_by ? (
            <>
              <DescriptionTerm>Asked by</DescriptionTerm>
              <DescriptionDetails>
                {person(approval.requested_by)}
              </DescriptionDetails>
            </>
          ) : null}
          {approval.on_behalf_of ? (
            <>
              <DescriptionTerm>The run acts for</DescriptionTerm>
              <DescriptionDetails>
                {person(approval.on_behalf_of)}
              </DescriptionDetails>
            </>
          ) : null}
          <DescriptionTerm>Can answer</DescriptionTerm>
          <DescriptionDetails>
            {approval.approvers?.length
              ? people(approval.approvers)
              : "Admins of the project"}
          </DescriptionDetails>
          {approval.escalate_to?.length ? (
            <>
              <DescriptionTerm>
                {approval.escalated_at
                  ? "Can answer since it escalated"
                  : "Can answer if it escalates"}
              </DescriptionTerm>
              <DescriptionDetails>
                {people(approval.escalate_to)}
              </DescriptionDetails>
            </>
          ) : null}
          <DescriptionTerm>Run</DescriptionTerm>
          <DescriptionDetails className="flex min-w-0 items-center gap-1">
            <Link
              className="type-id underline underline-offset-4 focus-visible:outline-focus"
              params={{ id: approval.run_id }}
              title={approval.run_id}
              to="/app/runs/$id"
            >
              {shortRunId(approval.run_id)}
            </Link>
            <CopyButton
              aria-label="Copy run ID"
              className="size-7"
              text={approval.run_id}
            />
          </DescriptionDetails>
        </DescriptionList>
      </CardContent>
    </Card>
  );
}
