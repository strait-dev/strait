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

/** The symbol without the name, for a place too narrow for both. */
export function BrandMark({ className }: { className?: string }) {
  return (
    <svg
      aria-hidden="true"
      className={cn("size-6 shrink-0", className)}
      fill="currentColor"
      viewBox="10 10 44 44"
      xmlns="http://www.w3.org/2000/svg"
    >
      <path d="M24 10H49.5A4.5 4.5 0 0 1 54 14.5V25.5A4.5 4.5 0 0 1 49.5 30H37.25C32.2 30 31.4 32.5 26.75 32.5H24A11.25 11.25 0 0 1 24 10Z" />
      <path d="M40 54H14.5A4.5 4.5 0 0 1 10 49.5V38.5A4.5 4.5 0 0 1 14.5 34H26.75C31.8 34 32.6 31.5 37.25 31.5H40A11.25 11.25 0 0 1 40 54Z" />
    </svg>
  );
}
