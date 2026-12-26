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
import { AlertIcon } from "@/lib/icons";

const NotFound = () => (
  <Empty border={false} className="min-h-[60dvh]">
    <EmptyHeader>
      <EmptyMedia media="icon" size="lg">
        <HugeiconsIcon className="size-6" icon={AlertIcon} />
      </EmptyMedia>
      <EmptyTitle className="type-section">Page not found</EmptyTitle>
      <EmptyDescription>
        No page has this address. Check it for a typo, or start again from home.
      </EmptyDescription>
    </EmptyHeader>
    <EmptyContent className="flex-row justify-center">
      <Button
        onClick={() => window.history.back()}
        type="button"
        variant="outline"
      >
        Go back
      </Button>
      <Button render={<Link to="/" />}>Go home</Button>
    </EmptyContent>
  </Empty>
);

export default NotFound;
