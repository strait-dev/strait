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
import { HelpCircleIcon } from "@/lib/icons";
import { DISCUSSIONS_URL, DOCS_URL, ISSUES_URL } from "@/lib/project-links";
import ExternalLinkButton from "./external-link-button";

const SupportDialog = () => (
  <Credenza
    onOpenChange={(isOpen) => {
      if (isOpen) {
        getPostHog()?.capture("support_opened");
      }
    }}
  >
    <CredenzaTrigger
      render={
        <Button
          aria-label="Get help"
          className="text-muted-foreground group-data-[active=true]/menu-button:text-primary"
          size="icon"
          type="button"
          variant="outline"
        >
          <HugeiconsIcon
            aria-hidden="true"
            className="size-4"
            icon={HelpCircleIcon}
          />
          <span className="sr-only">Get help</span>
        </Button>
      }
    />

    <CredenzaContent>
      <CredenzaHeader>
        <CredenzaTitle>Need help?</CredenzaTitle>
        <CredenzaDescription>
          Start with the documentation. For anything else, ask the community on
          GitHub.
        </CredenzaDescription>
      </CredenzaHeader>

      <div className="flex flex-col gap-2 pb-4">
        <ExternalLinkButton href={DOCS_URL}>
          Read the documentation
        </ExternalLinkButton>
        <ExternalLinkButton href={DISCUSSIONS_URL}>
          Ask a question in Discussions
        </ExternalLinkButton>
        <ExternalLinkButton href={ISSUES_URL}>Report a bug</ExternalLinkButton>
      </div>
    </CredenzaContent>
  </Credenza>
);

export default SupportDialog;
