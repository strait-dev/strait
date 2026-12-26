import { Badge } from "@setluca/ui/components/badge";

const SHOWN = 3;

/** The first few names in a cell, and how many more there are. The rest is in the title and for a screen reader. */
export function BadgeList({ values }: { values: string[] }) {
  const rest = values.slice(SHOWN);
  return (
    <div className="flex flex-wrap items-center gap-1">
      {values.slice(0, SHOWN).map((value) => (
        <Badge className="font-mono" key={value} size="xs" variant="outline">
          {value}
        </Badge>
      ))}
      {rest.length > 0 ? (
        <span className="text-muted-foreground text-xs" title={rest.join(", ")}>
          +{rest.length}
          <span className="sr-only"> more: {rest.join(", ")}</span>
        </span>
      ) : null}
    </div>
  );
}
