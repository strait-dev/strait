import { Card, CardContent } from "@setluca/ui/components/card";
import type { ReactNode } from "react";
import { BrandLogo } from "@/components/common/brand-logo";

type AuthLayoutProps = {
  children: ReactNode;
  title: string;
  description?: string;
};

const AuthLayout = ({ children, title, description }: AuthLayoutProps) => (
  <main className="flex min-h-dvh w-full items-center justify-center p-4">
    <Card className="w-full max-w-[450px] overflow-hidden">
      <CardContent className="flex flex-col gap-4 p-6 sm:p-8">
        <div className="flex flex-col items-center gap-2">
          <div className="mb-1">
            <BrandLogo className="h-8" />
          </div>
          <h1 className="text-balance text-center text-h4">{title}</h1>
          {description ? (
            <p className="text-pretty text-center text-description text-muted-foreground">
              {description}
            </p>
          ) : null}
        </div>
        {children}
      </CardContent>
    </Card>
  </main>
);

export default AuthLayout;
