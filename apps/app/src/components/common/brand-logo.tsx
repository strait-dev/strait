import { cn } from "@setluca/ui/utils";

/** The Strait logo: black on a light page, white on a dark one. */
export function BrandLogo({ className }: { className?: string }) {
  return (
    <>
      <img
        alt="Strait"
        className={cn("h-6 w-auto dark:hidden", className)}
        height={24}
        src="/strait-lockup-black.svg"
        width={114}
      />
      <img
        alt="Strait"
        className={cn("hidden h-6 w-auto dark:block", className)}
        height={24}
        src="/strait-lockup-white.svg"
        width={114}
      />
    </>
  );
}
