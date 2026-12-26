import { HugeiconsIcon } from "@hugeicons/react";
import { cn } from "@setluca/ui/utils";
import { CheckCircleIcon, ClockIcon, XCircleIcon } from "@/lib/icons";
import { statusColor, statusTone } from "@/lib/status-color";

const ICONS = {
  success: CheckCircleIcon,
  failure: XCircleIcon,
  waiting: ClockIcon,
} as const;

type StatusGlyphProps = { status: string; reached?: boolean };

/** The shape and the color of a status. The words next to it say the same. */
export function StatusGlyph({ status, reached = true }: StatusGlyphProps) {
  const tone = statusTone(status);
  const color = reached ? statusColor(status) : "var(--muted-foreground)";
  if (
    reached &&
    (tone === "success" || tone === "failure" || tone === "waiting")
  ) {
    return (
      <HugeiconsIcon
        aria-hidden="true"
        className="shrink-0"
        color={color}
        icon={ICONS[tone]}
        size={14}
        strokeWidth={2}
      />
    );
  }
  return (
    <span
      aria-hidden="true"
      className="flex size-3.5 shrink-0 items-center justify-center"
    >
      <span
        className={cn(
          "size-2 rounded-full border-[1.5px]",
          reached && tone === "active" && "motion-safe:animate-pulse"
        )}
        style={{
          borderColor: color,
          background: reached && tone === "active" ? color : undefined,
        }}
      />
    </span>
  );
}
