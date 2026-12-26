import { Card, CardContent } from "@setluca/ui/components/card";
import { ChartEmptyState } from "@setluca/ui/components/chart-empty-state";
import { useMemo } from "react";
import { definitionGraph } from "@/components/run-graph/model";
import { RunGraphView } from "@/components/run-graph/run-graph";
import { kindOf } from "@/components/run-graph/words";
import { PipelineIcon } from "@/lib/icons";

type PipelineDAGFlowProps = {
  steps: {
    id: string;
    name: string;
    type: string;
    status: string;
    dependencies: string[];
  }[];
};

/** The steps of a pipeline as it is defined, in the graph that its runs are shown in. */
const PipelineDAGFlow = ({ steps }: PipelineDAGFlowProps) => {
  // The parent maps API steps into a fresh array on every render. The key keeps the graph the same until the steps
  // really change, so that a render of the page does not lay it out and move it again.
  const stepsKey = JSON.stringify(steps);
  // react-doctor-disable-next-line react-doctor/react-compiler-no-manual-memoization -- the build does not run React Compiler, so this memo is what keeps the graph stable.
  const model = useMemo(
    () => definitionGraph(JSON.parse(stepsKey) as typeof steps),
    [stepsKey]
  );

  if (steps.length === 0) {
    return (
      <Card className="h-[400px] w-full" variant="outline">
        <CardContent className="flex h-full items-center justify-center">
          <ChartEmptyState
            icon={PipelineIcon}
            message="Add pipeline steps to display the execution graph."
            title="No steps to display"
          />
        </CardContent>
      </Card>
    );
  }

  return (
    <div className="overflow-hidden rounded-lg border bg-card">
      <RunGraphView label="Graph of the pipeline" model={model} />
      <ol className="sr-only">
        {steps.map(({ id, name, type, dependencies }) => (
          <li key={id}>
            {`${name}, ${kindOf(type).label}, ${
              dependencies.length > 0
                ? `after ${dependencies.join(", ")}`
                : "first"
            }`}
          </li>
        ))}
      </ol>
    </div>
  );
};

export default PipelineDAGFlow;
