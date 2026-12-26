import { Badge } from "@setluca/ui/components/badge";

/** The tags of a job or a pipeline. Nothing without any. */
export function Tags({ tags }: { tags?: Record<string, string> }) {
  const entries = Object.entries(tags ?? {});
  if (entries.length === 0) {
    return null;
  }
  return (
    <ul aria-label="Tags" className="flex flex-wrap gap-1.5">
      {entries.map(([key, value]) => (
        <li key={key}>
          <Badge variant="secondary">
            {key}: {value}
          </Badge>
        </li>
      ))}
    </ul>
  );
}
