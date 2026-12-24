import type { ReactNode } from "react";
import { BrandLogo } from "@/components/common/brand-logo";

type AuthLayoutProps = {
  children: ReactNode;
  title: string;
  description?: string;
};

const AuthLayout = ({ children, title, description }: AuthLayoutProps) => (
  <main className="flex min-h-dvh w-full flex-col items-center px-4 py-10 sm:justify-center">
    <div className="flex w-full max-w-sm flex-col gap-8">
      <BrandLogo className="h-6 self-start" />
      <header className="flex flex-col gap-1.5">
        <h1 className="text-balance font-semibold text-2xl leading-tight tracking-[-0.02em]">
          {title}
        </h1>
        {description ? (
          <p className="text-pretty text-muted-foreground text-sm leading-normal">
            {description}
          </p>
        ) : null}
      </header>
      <div className="flex flex-col gap-5">{children}</div>
    </div>
  </main>
);

export default AuthLayout;
