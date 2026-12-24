import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@setluca/ui/components/empty";
import { useState } from "react";
import { RESOURCE_TABLE_EMPTY_CLASS_NAME } from "@/components/tables/resource-table";
import { useOrganizationRole } from "@/hooks/auth/use-permissions";
import { BriefcaseIcon, PlusIcon } from "@/lib/icons";
import type { AuthUser } from "@/routes/__root";
import CreateProjectDialog from "../project/create-project-dialog";

type Props = {
  user: AuthUser;
};

const NoProjectState = ({ user }: Props) => {
  const [createOpen, setCreateOpen] = useState(false);
  const organizationId = user.defaultOrganizationId;
  const { role, isAdmin } = useOrganizationRole(organizationId, user.id);
  // Only an owner or admin of the organization creates a project.
  const mustAsk = role !== null && !isAdmin;

  return (
    <Empty border={false} className={RESOURCE_TABLE_EMPTY_CLASS_NAME}>
      <EmptyHeader>
        <EmptyMedia media="icon" size="lg">
          <HugeiconsIcon
            className="size-6 text-foreground"
            icon={BriefcaseIcon}
          />
        </EmptyMedia>
        <EmptyTitle className="type-section">No project selected</EmptyTitle>
        <EmptyDescription>
          {mustAsk
            ? "Ask an owner or admin of your organization for a role in a project."
            : "A project holds your jobs, pipelines and workflows. Create one to start."}
        </EmptyDescription>
      </EmptyHeader>

      {organizationId && isAdmin ? (
        <EmptyContent>
          <Button onClick={() => setCreateOpen(true)} variant="brand-solid">
            <HugeiconsIcon className="size-4" icon={PlusIcon} />
            Create project
          </Button>
          <CreateProjectDialog
            onOpenChange={setCreateOpen}
            open={createOpen}
            organizationId={organizationId}
          />
        </EmptyContent>
      ) : null}
      {organizationId ? null : (
        <EmptyContent className="text-muted-foreground text-sm">
          Create an organization first, then create a project inside it.
        </EmptyContent>
      )}
    </Empty>
  );
};

export default NoProjectState;
