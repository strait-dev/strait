import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  Credenza,
  CredenzaContent,
  CredenzaDescription,
  CredenzaHeader,
  CredenzaTitle,
  CredenzaTrigger,
} from "@setluca/ui/components/credenza";
import { getPostHog } from "@/lib/analytics";
import { ChatIcon } from "@/lib/icons";
import { DISCUSSIONS_URL, ISSUES_URL } from "@/lib/project-links";
import ExternalLinkButton from "./external-link-button";

const FeedbackDialog = () => (
  <Credenza
    onOpenChange={(isOpen) => {
      if (isOpen) {
        getPostHog()?.capture("feedback_opened");
      }
    }}
  >
    <CredenzaTrigger
      render={
        <Button
          aria-label="Send feedback"
          className="text-muted-foreground group-data-[active=true]/menu-button:text-primary"
          size="icon"
          type="button"
          variant="outline"
        >
          <HugeiconsIcon
            aria-hidden="true"
            className="size-4"
            icon={ChatIcon}
          />
          <span className="sr-only">Send feedback</span>
        </Button>
      }
    />

    <CredenzaContent>
      <CredenzaHeader>
        <CredenzaTitle>Do you have any suggestions?</CredenzaTitle>
        <CredenzaDescription>
          Strait is open source. Tell us what to improve on GitHub.
        </CredenzaDescription>
      </CredenzaHeader>

      <div className="flex flex-col gap-2 pb-4">
        <ExternalLinkButton href={ISSUES_URL}>
          Report a bug or request a feature
        </ExternalLinkButton>
        <ExternalLinkButton href={DISCUSSIONS_URL}>
          Share an idea in Discussions
        </ExternalLinkButton>
      </div>
    </CredenzaContent>
  </Credenza>
);

export default FeedbackDialog;
