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
import { Link } from "@tanstack/react-router";
import { SearchIcon } from "@/lib/icons";

type EntityNotFoundProps = {
  entity: string;
  backTo?: string;
  backLabel?: string;
};

const EntityNotFound = ({ entity, backTo, backLabel }: EntityNotFoundProps) => {
  const back = backTo ?? "/app";
  const label = backLabel ?? `Back to ${entity}s`;

  return (
    <Empty border={false} className="min-h-[350px]">
      <EmptyHeader>
        <EmptyMedia media="icon" size="lg">
          <HugeiconsIcon className="size-6 text-foreground" icon={SearchIcon} />
        </EmptyMedia>
        <EmptyTitle>{entity} not found</EmptyTitle>
        <EmptyDescription>
          This {entity.toLowerCase()} doesn't exist or was removed. Check the
          address.
        </EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <Button render={<Link to={back} />} variant="outline">
          {label}
        </Button>
      </EmptyContent>
    </Empty>
  );
};

export default EntityNotFound;
