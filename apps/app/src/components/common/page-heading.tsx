import {
  PageHeader,
  PageHeaderActions,
  PageHeaderContent,
  PageHeaderDescription,
  PageHeaderHeading,
  PageHeaderTitle,
} from "@setluca/ui/components/page-header";
import type { ReactNode } from "react";

type PageHeadingProps = {
  /** The buttons of the page. The main one comes last. */
  actions?: ReactNode;
  /** The state of the thing on the page, next to its name. */
  badge?: ReactNode;
  description?: ReactNode;
  title: ReactNode;
};

/** The name of a page, what it is for, and what a person can do on it. */
export function PageHeading({
  actions,
  badge,
  description,
  title,
}: PageHeadingProps) {
  return (
    <PageHeader className="pb-4">
      <PageHeaderContent>
        <PageHeaderHeading className="flex-wrap items-center">
          <PageHeaderTitle>{title}</PageHeaderTitle>
          {badge}
        </PageHeaderHeading>
        {description ? (
          <PageHeaderDescription className="max-w-3xl">
            {description}
          </PageHeaderDescription>
        ) : null}
      </PageHeaderContent>
      {actions ? <PageHeaderActions>{actions}</PageHeaderActions> : null}
    </PageHeader>
  );
}
