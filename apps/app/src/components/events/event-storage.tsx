import {
  Alert,
  AlertDescription,
  AlertTitle,
} from "@setluca/ui/components/alert";
import { useQuery } from "@tanstack/react-query";
import { eventStorageQueryOptions } from "@/hooks/api/use-events";

const numberFormat = new Intl.NumberFormat("en-US");

/**
 * How many events the project keeps stored against its stored_events limit.
 * At the limit, every route that stores an event answers 429 until older
 * events are deleted.
 */
export function EventStorage() {
  const { data } = useQuery(eventStorageQueryOptions());
  if (!data) {
    return null;
  }
  const stored = numberFormat.format(data.stored);
  if (data.full && data.limit !== null) {
    return (
      <Alert variant="destructive">
        <AlertTitle>New events are refused</AlertTitle>
        <AlertDescription>
          This project keeps {stored} stored events, its limit of{" "}
          {numberFormat.format(data.limit)}. Sending an event answers 429 until
          older events are deleted, once they are past the event retention and
          no open run may still take them.
        </AlertDescription>
      </Alert>
    );
  }
  return (
    <p className="text-muted-foreground text-sm tabular-nums">
      {data.limit === null
        ? `${stored} stored events`
        : `${stored} of ${numberFormat.format(data.limit)} stored events`}
    </p>
  );
}
