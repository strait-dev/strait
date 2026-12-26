import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import type { ReactNode } from "react";
import { ArrowUpRightIcon } from "@/lib/icons";

type Props = {
  href: string;
  children: ReactNode;
};

/** A full-width outline button that opens a public page in a new tab. */
const ExternalLinkButton = ({ href, children }: Props) => (
  <a className="block" href={href} rel="noopener noreferrer" target="_blank">
    <Button className="w-full justify-between" type="button" variant="outline">
      {children}
      <HugeiconsIcon
        aria-hidden="true"
        className="size-4"
        icon={ArrowUpRightIcon}
      />
    </Button>
  </a>
);

export default ExternalLinkButton;
