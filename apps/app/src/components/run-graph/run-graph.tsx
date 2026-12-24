import { Skeleton } from "@setluca/ui/components/skeleton";
import { cn } from "@setluca/ui/utils";
import {
  lazy,
  Suspense,
  useCallback,
  useMemo,
  useRef,
  useSyncExternalStore,
} from "react";
import {
  type Direction,
  fitZoom,
  layoutGraph,
  PADDING,
  type Size,
} from "./layout";
import { type GraphModel, type GraphNode, hasFailed, isOpen } from "./model";

// The library behind the canvas is large, and the page can be read before it is here.
const GraphCanvas = lazy(() => import("./graph-canvas"));

const STEP: Size = { width: 184, height: 56 };
/** Two of these fit next to each other in the side sheet and on a phone. */
const COMPACT_STEP_WIDTH = 164;
const END: Size = { width: 144, height: 56 };
const ERROR_HEIGHT = 36;
const FIXED_KINDS = new Set(["trigger", "queue", "result", "between_steps"]);

/** Below this width the steps go down the page and not to the side. */
const NARROW = 560;

function sizeOf(node: GraphNode, stepWidth: number): Size {
  const { height } = STEP;
  const width = FIXED_KINDS.has(node.kind) ? END.width : stepWidth;
  const shows =
    node.error &&
    node.kind !== "earlier_tries" &&
    (hasFailed(node) || isOpen(node));
  return shows
    ? { width: Math.max(width, stepWidth), height: height + ERROR_HEIGHT }
    : { width, height };
}

/** The width of an element, and nothing until the page is in the browser. */
function useWidth() {
  const element = useRef<HTMLDivElement>(null);
  const subscribe = useCallback((onChange: () => void) => {
    const observer = new ResizeObserver(onChange);
    if (element.current) {
      observer.observe(element.current);
    }
    return () => observer.disconnect();
  }, []);
  const width = useSyncExternalStore(
    subscribe,
    () => element.current?.clientWidth ?? 0,
    () => 0
  );
  return [element, width] as const;
}

type RunGraphProps = {
  model: GraphModel;
  /** What the graph shows, for a reader who does not see it. */
  label: string;
  focusId?: string;
  pickedId?: string;
  onSelect?: (id: string | undefined) => void;
  compact?: boolean;
  isLoading?: boolean;
  className?: string;
};

const HEIGHTS = {
  full: { least: 220, most: 460 },
  compact: { least: 160, most: 260 },
} as const;

/** The graph of a run or of a definition. It takes the height that it needs, within limits. */
export function RunGraphView({
  model,
  label,
  compact = false,
  isLoading = false,
  className,
  ...canvas
}: RunGraphProps) {
  const [element, width] = useWidth();
  const direction: Direction = width > 0 && width < NARROW ? "down" : "right";
  const layout = useMemo(
    () =>
      layoutGraph(
        model.nodes.map((node) => ({
          id: node.id,
          ...sizeOf(
            node,
            compact || direction === "down" ? COMPACT_STEP_WIDTH : STEP.width
          ),
        })),
        model.edges,
        direction
      ),
    [model, direction, compact]
  );
  const { least, most } = HEIGHTS[compact ? "compact" : "full"];
  // The room for the buttons below the steps is part of the graph on a phone, where they would cover a step.
  const zoom = Math.max(
    fitZoom(layout, { width: width || layout.width, height: 10_000 }),
    0.8
  );
  const height = Math.round(
    Math.min(Math.max(layout.height * zoom + 4 * PADDING, least), most)
  );
  const frame = useMemo(() => ({ width, height }), [width, height]);
  const placeholder = <Skeleton className="size-full rounded-none" />;
  return (
    <section
      aria-label={label}
      className={cn("w-full overflow-hidden", className)}
      ref={element}
      style={{ height }}
    >
      {width > 0 && !isLoading ? (
        <Suspense fallback={placeholder}>
          <GraphCanvas
            compact={compact}
            direction={direction}
            frame={frame}
            // Which way the graph goes decides where everything is, so it opens again.
            key={direction}
            layout={layout}
            model={model}
            {...canvas}
          />
        </Suspense>
      ) : (
        placeholder
      )}
    </section>
  );
}
