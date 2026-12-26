import { Timestamp } from "@setluca/ui/components/timestamp";
import { formatRelativeTime } from "@/lib/format";

type RelativeTimeProps = {
  /** False inside a link or a button, which take the focus themselves. */
  focusable?: boolean;
  value: string;
};

/** How long ago something happened. Hover or focus it for the full date. */
export function RelativeTime({ focusable = true, value }: RelativeTimeProps) {
  return (
    <Timestamp
      className="whitespace-nowrap tabular-nums"
      dateTime={value}
      suppressHydrationWarning
      tabIndex={focusable ? 0 : -1}
    >
      {formatRelativeTime(value)}
    </Timestamp>
  );
}
