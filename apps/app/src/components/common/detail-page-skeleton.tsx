import { Card, CardContent, CardHeader } from "@setluca/ui/components/card";
import { Shell } from "@setluca/ui/components/shell";
import { Skeleton } from "@setluca/ui/components/skeleton";

const METRIC_KEYS = ["metric-0", "metric-1", "metric-2", "metric-3"];
const TAB_KEYS = ["tab-0", "tab-1", "tab-2"];
const ROW_KEYS = ["row-0", "row-1", "row-2", "row-3", "row-4", "row-5"];

const DetailPageSkeleton = () => (
  <Shell aria-busy="true" data-page-skeleton="">
    <div className="flex items-start justify-between pb-1">
      <div className="flex flex-col gap-2">
        <Skeleton className="h-7 w-64 max-w-full" />
        <Skeleton className="h-3.5 w-40" />
      </div>
      <Skeleton className="h-9 w-24" />
    </div>
    <div className="grid gap-4 md:grid-cols-4">
      {METRIC_KEYS.map((key) => (
        <Card key={key}>
          <CardContent>
            <Skeleton className="mb-2 h-4 w-20" />
            <Skeleton className="h-6 w-16" />
          </CardContent>
        </Card>
      ))}
    </div>
    <Card>
      <CardHeader>
        <div className="flex gap-4">
          {TAB_KEYS.map((key) => (
            <Skeleton className="h-8 w-24" key={key} />
          ))}
        </div>
      </CardHeader>
      <CardContent className="space-y-3">
        {ROW_KEYS.map((key) => (
          <Skeleton className="h-4 w-full" key={key} />
        ))}
      </CardContent>
    </Card>
  </Shell>
);

export default DetailPageSkeleton;
