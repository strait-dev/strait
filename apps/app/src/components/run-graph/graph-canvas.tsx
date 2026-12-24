import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { cn } from "@setluca/ui/utils";
import {
  Background,
  BaseEdge,
  type Edge,
  type EdgeProps,
  Handle,
  MiniMap,
  type Node,
  type NodeProps,
  Panel,
  Position,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { useReducedMotion } from "motion/react";
import { useTheme } from "next-themes";
import {
  createContext,
  type KeyboardEvent,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { PlusIcon } from "@/lib/icons";
import { SPRING } from "@/lib/motion";
import { statusColor } from "@/lib/status-color";
import { Took } from "./elapsed";
import {
  type Box,
  BUTTON_ROW,
  type Direction,
  fits,
  type GraphLayout,
  PADDING,
  type Point,
  routePath,
  type Size,
  type View,
  viewOf,
} from "./layout";
import {
  type GraphEdge,
  type GraphModel,
  type GraphNode,
  hasFailed,
  isOpen,
} from "./model";
import "./run-graph.css";
import { StatusGlyph } from "./status-glyph";
import { kindOf, statusText } from "./words";

/** How an edge looks: what went through it, or what still has to. */
type Flow = "done" | "running" | "waiting" | "failed" | "ahead" | "defined";

type StepFlowNode = Node<{ node: GraphNode; isNew: boolean }, "step">;
type StepFlowEdge = Edge<
  { points: Point[]; flow: Flow; direction: Direction; isDense: boolean },
  "step"
>;

const FLOW_COLORS: Record<Flow, string> = {
  done: "var(--muted-foreground)",
  defined: "var(--muted-foreground)",
  ahead: "var(--muted-foreground)",
  running: statusColor("running"),
  waiting: statusColor("waiting"),
  failed: statusColor("failed"),
};

function flowOf(source: GraphNode, target: GraphNode): Flow {
  if (target.status === undefined) {
    return "defined";
  }
  if (!(source.reached && (target.reached || isOpen(target)))) {
    return "ahead";
  }
  if (isOpen(target)) {
    return target.status === "running" ? "running" : "waiting";
  }
  return hasFailed(source) && hasFailed(target) ? "failed" : "done";
}

type Selection = {
  selectedId: string | undefined;
  /** The one node that the tab key reaches. The arrow keys go on from it. */
  tabId: string | undefined;
  direction: Direction;
  onSelect?: (id: string) => void;
  onArrow: (event: KeyboardEvent, id: string) => void;
};
const SelectionContext = createContext<Selection>({
  selectedId: undefined,
  tabId: undefined,
  direction: "right",
  onArrow: () => undefined,
});

/** The parts of a node read one after the other, for the name of its button. */
const describe = (node: GraphNode) =>
  [
    node.label,
    statusText(node),
    node.attempt && node.attempt > 1 && node.step ? `try ${node.attempt}` : "",
    node.branch ? `in ${node.branch}` : "",
  ]
    .filter(Boolean)
    .join(", ");

/** The name of a step, its status, how long it took and why it failed. */
function NodeContent({
  node,
  isMarked,
}: {
  node: GraphNode;
  isMarked: boolean;
}) {
  const isThere = node.reached || isOpen(node);
  const isPart = node.step !== undefined || node.status === undefined;
  // The trigger and the result are moments.
  // A step that waits to retry has no room for its time next to its try, and the panel shows both.
  const hasTime =
    node.kind !== "trigger" &&
    node.kind !== "result" &&
    node.status !== "retrying";
  const showsTry = node.step && node.attempt !== undefined && node.attempt > 1;
  return (
    <>
      <span className="flex min-w-0 items-center gap-1.5">
        <HugeiconsIcon
          aria-hidden="true"
          className="shrink-0 text-muted-foreground"
          icon={kindOf(node.kind).icon}
          size={14}
          strokeWidth={2}
        />
        <span
          className={cn(
            "truncate font-medium text-xs",
            isPart && "font-mono",
            !isThere && "text-muted-foreground"
          )}
          title={node.label}
        >
          {node.label}
        </span>
      </span>
      <span className="flex min-w-0 items-center gap-1.5 text-muted-foreground text-xs tabular-nums">
        {node.status && !node.note ? (
          <StatusGlyph reached={isThere} status={node.status} />
        ) : null}
        <span className={cn("truncate", isMarked && "text-foreground")}>
          {statusText(node)}
        </span>
        {showsTry ? <span className="shrink-0">try {node.attempt}</span> : null}
        <span className="ms-auto shrink-0">
          {hasTime ? <Took node={node} /> : null}
        </span>
      </span>
      {node.error && isMarked ? (
        <span className="line-clamp-2 break-words text-xs">{node.error}</span>
      ) : null}
    </>
  );
}

function StepNode({ data: { node, isNew } }: NodeProps<StepFlowNode>) {
  const { selectedId, tabId, direction, onSelect, onArrow } =
    useContext(SelectionContext);
  const failed = hasFailed(node) && node.kind !== "earlier_tries";
  const open = isOpen(node);
  const color = node.status ? statusColor(node.status) : undefined;
  const marked = failed || open;
  const className = cn(
    "flex size-full flex-col justify-center gap-1 rounded-lg border bg-card px-2.5 text-start",
    !(node.reached || open) && "border-dashed bg-transparent",
    isNew && "run-graph-new",
    selectedId === node.id && "ring-2 ring-foreground"
  );
  const style = marked
    ? {
        borderColor: color,
        background: `color-mix(in oklab, ${color} 8%, var(--card))`,
      }
    : undefined;
  const content = <NodeContent isMarked={marked} node={node} />;
  const [inSide, outSide] =
    direction === "right"
      ? [Position.Left, Position.Right]
      : [Position.Top, Position.Bottom];
  return (
    <>
      <Handle
        className="invisible"
        isConnectable={false}
        position={inSide}
        type="target"
      />
      {onSelect ? (
        <button
          aria-label={describe(node)}
          aria-pressed={selectedId === node.id}
          className={cn(
            className,
            // The library turns the mouse off for a node that nothing can drag or select.
            "nopan pointer-events-auto cursor-pointer outline-none transition-[background-color,border-color] duration-(--duration-base) hover:border-muted-foreground focus-visible:outline-focus"
          )}
          data-node-id={node.id}
          onClick={() => onSelect(node.id)}
          onKeyDown={(event) => onArrow(event, node.id)}
          style={style}
          tabIndex={tabId === node.id ? 0 : -1}
          type="button"
        >
          {content}
        </button>
      ) : (
        <div className={className} style={style}>
          {content}
        </div>
      )}
      <Handle
        className="invisible"
        isConnectable={false}
        position={outSide}
        type="source"
      />
    </>
  );
}

function StepEdge({ data }: EdgeProps<StepFlowEdge>) {
  if (!data) {
    return null;
  }
  const { points, flow, direction, isDense } = data;
  const path = routePath(points, direction);
  const isQuiet = flow === "done" || flow === "defined" || flow === "ahead";
  // The quiet color is solid, because many clear lines on top of each other would add up to a bright band.
  const stroke = isQuiet
    ? `color-mix(in oklab, ${FLOW_COLORS[flow]} ${isDense ? 30 : 50}%, var(--card))`
    : FLOW_COLORS[flow];
  return (
    <>
      <BaseEdge
        path={path}
        style={{
          stroke,
          strokeWidth: 1.5,
          strokeDasharray: flow === "ahead" ? "3 4" : undefined,
        }}
      />
      {flow === "running" ? (
        <circle
          className="run-graph-flow"
          fill={FLOW_COLORS.running}
          r={3.5}
          style={{ offsetPath: `path("${path}")` }}
        />
      ) : null}
    </>
  );
}

const DENSE_EDGES = 80;

const nodeTypes = { step: StepNode };
const edgeTypes = { step: StepEdge };

const FORWARD: Record<Direction, string> = {
  right: "ArrowRight",
  down: "ArrowDown",
};
const BACK: Record<Direction, string> = { right: "ArrowLeft", down: "ArrowUp" };
const NEXT_BESIDE: Record<Direction, string> = {
  right: "ArrowDown",
  down: "ArrowRight",
};
const LAST_BESIDE: Record<Direction, string> = {
  right: "ArrowUp",
  down: "ArrowLeft",
};

/** The node that an arrow key goes to: along an edge, or to the step beside this one. */
export function nodeAfterKey(
  key: string,
  id: string,
  direction: Direction,
  edges: readonly GraphEdge[],
  ranks: readonly string[][]
): string | undefined {
  if (key === FORWARD[direction]) {
    return edges.find(({ source }) => source === id)?.target;
  }
  if (key === BACK[direction]) {
    return edges.find(({ target }) => target === id)?.source;
  }
  const rank = ranks.find((ids) => ids.includes(id)) ?? [];
  if (key === NEXT_BESIDE[direction]) {
    return rank[rank.indexOf(id) + 1];
  }
  if (key === LAST_BESIDE[direction]) {
    return rank[rank.indexOf(id) - 1];
  }
}

const isInView = (box: Box, { x, y, zoom }: View, frame: Size) =>
  box.x * zoom + x >= 0 &&
  box.y * zoom + y >= 0 &&
  (box.x + box.width) * zoom + x <= frame.width &&
  (box.y + box.height) * zoom + y <= frame.height;

export type GraphCanvasProps = {
  model: GraphModel;
  layout: GraphLayout;
  direction: Direction;
  frame: Size;
  /** The node that the graph opens on and follows. */
  focusId?: string;
  /** The node that a person chose. While there is none, the graph follows the focus. */
  pickedId?: string;
  /** Leave it out for a graph with nothing to select. */
  onSelect?: (id: string | undefined) => void;
  /** Leaves out the buttons and the map. */
  compact?: boolean;
};

const MS = 1000;

function Canvas({
  model,
  layout,
  direction,
  frame,
  focusId,
  pickedId,
  onSelect,
  compact = false,
}: GraphCanvasProps) {
  const { setViewport, getViewport, zoomIn, zoomOut } = useReactFlow();
  const reducedMotion = useReducedMotion();
  const { resolvedTheme } = useTheme();
  const holder = useRef<HTMLDivElement>(null);
  const [moved, setMoved] = useState(false);
  const following = pickedId === undefined && !moved;
  const selectedId = onSelect ? (pickedId ?? focusId) : undefined;
  const wholeFits = fits(layout, frame);
  // The map of one long line would say nothing.
  const hasMap =
    !(compact || wholeFits) &&
    frame.width >= 640 &&
    layout.height > frame.height;
  // Nodes that come later fade in. The ones the graph opens with are just there.
  const [firstIds] = useState(() => new Set(model.nodes.map(({ id }) => id)));

  const nodes = useMemo<StepFlowNode[]>(
    () =>
      model.nodes.flatMap((node) => {
        const box = layout.boxes.get(node.id);
        if (!box) {
          return [];
        }
        const { x, y, width, height } = box;
        return [
          {
            id: node.id,
            type: "step" as const,
            position: { x, y },
            width,
            height,
            measured: { width, height },
            data: { node, isNew: !firstIds.has(node.id) },
          },
        ];
      }),
    [model, layout, firstIds]
  );
  const edges = useMemo<StepFlowEdge[]>(() => {
    const byId = new Map(model.nodes.map((node) => [node.id, node]));
    return model.edges.flatMap(({ id, source, target }) => {
      const [from, to] = [byId.get(source), byId.get(target)];
      const points = layout.routes.get(id);
      return from && to && points
        ? [
            {
              id,
              source,
              target,
              type: "step" as const,
              data: {
                points,
                direction,
                flow: flowOf(from, to),
                isDense: model.edges.length > DENSE_EDGES,
              },
            },
          ]
        : [];
    });
  }, [model, layout, direction]);

  const duration = reducedMotion ? 0 : SPRING.move.duration * MS;
  const targetId = pickedId ?? focusId;
  const box = targetId ? layout.boxes.get(targetId) : undefined;
  const [firstView] = useState(() => viewOf(layout, frame, box));
  const opened = useRef(false);
  useEffect(() => {
    if (!opened.current) {
      opened.current = true;
      return;
    }
    if (following || (box && !isInView(box, getViewport(), frame))) {
      setViewport(viewOf(layout, frame, box), { duration });
    }
  }, [box, layout, frame, following, duration, setViewport, getViewport]);

  const selection = useMemo<Selection>(
    () => ({
      selectedId,
      tabId: selectedId ?? model.nodes[0]?.id,
      direction,
      onSelect,
      onArrow: (event, id) => {
        const next = nodeAfterKey(
          event.key,
          id,
          direction,
          model.edges,
          layout.ranks
        );
        if (next === undefined) {
          return;
        }
        event.preventDefault();
        onSelect?.(next);
        // The view moves to it by itself. The browser would scroll the frame of the graph instead.
        holder.current
          ?.querySelector<HTMLElement>(`[data-node-id="${CSS.escape(next)}"]`)
          ?.focus({ preventScroll: true });
      },
    }),
    [selectedId, direction, onSelect, model, layout]
  );
  const focus = model.nodes.find(({ id }) => id === focusId);
  const showWhole = () => {
    setMoved(true);
    setViewport(viewOf(layout, frame, undefined), { duration });
  };

  const hasButtons = !compact;
  const isDown = direction === "down";
  const buttons = (
    <>
      <Button
        aria-label="Zoom in"
        onClick={() => {
          setMoved(true);
          zoomIn({ duration });
        }}
        size="icon-xs"
        variant="outline"
      >
        <HugeiconsIcon icon={PlusIcon} />
      </Button>
      <Button
        aria-label="Zoom out"
        onClick={() => {
          setMoved(true);
          zoomOut({ duration });
        }}
        size="icon-xs"
        variant="outline"
      >
        <span aria-hidden="true" className="h-0.5 w-2.5 bg-current" />
      </Button>
      {wholeFits && !moved ? null : (
        <Button onClick={showWhole} size="xs" variant="outline">
          Show all
        </Button>
      )}
    </>
  );

  return (
    <SelectionContext.Provider value={selection}>
      <div ref={holder} style={{ height: frame.height }}>
        <ReactFlow
          // It puts the class of the theme on the canvas, which would else turn a dark page light.
          colorMode={resolvedTheme === "light" ? "light" : "dark"}
          defaultViewport={firstView}
          edges={edges}
          edgesFocusable={false}
          edgeTypes={edgeTypes}
          elementsSelectable={false}
          maxZoom={1.5}
          minZoom={0.1}
          nodes={nodes}
          nodesConnectable={false}
          nodesDraggable={false}
          nodesFocusable={false}
          nodeTypes={nodeTypes}
          onMoveStart={(event) => {
            // Without an event the graph moved itself.
            if (event) {
              setMoved(true);
            }
          }}
          // A graph that is all there does not need to move, so a finger on it scrolls the page.
          panOnDrag={!wholeFits || moved}
          preventScrolling={false}
          proOptions={{ hideAttribution: true }}
          translateExtent={[
            [-frame.width / 2, -frame.height / 2],
            [layout.width + frame.width / 2, layout.height + frame.height / 2],
          ]}
          zoomOnDoubleClick={false}
          zoomOnScroll={false}
        >
          <Background color="var(--border-strong)" gap={PADDING} size={1} />
          {onSelect && focus && !following ? (
            <Panel position="top-right">
              <Button
                onClick={() => {
                  setMoved(false);
                  onSelect(undefined);
                }}
                size="xs"
                variant="outline"
              >
                Back to {focus.label}
              </Button>
            </Panel>
          ) : null}
          {hasButtons && !isDown ? (
            <Panel className="flex gap-1" position="bottom-left">
              {buttons}
            </Panel>
          ) : null}
          {hasMap ? (
            <MiniMap
              aria-hidden="true"
              bgColor="var(--card)"
              className="overflow-hidden rounded-md border"
              maskColor="color-mix(in oklab, var(--muted) 70%, transparent)"
              nodeColor={(item) => {
                const { node } = (item as StepFlowNode).data;
                return node.reached && node.status
                  ? statusColor(node.status)
                  : "var(--border-strong)";
              }}
              pannable
              style={{ width: 160, height: 72 }}
            />
          ) : null}
        </ReactFlow>
      </div>
      {/* A phone has no free corner in the graph, so they get a row of their own. */}
      {hasButtons && isDown ? (
        <div
          className="flex items-center gap-1 border-t px-3"
          style={{ height: BUTTON_ROW }}
        >
          {buttons}
        </div>
      ) : null}
    </SelectionContext.Provider>
  );
}

export default function GraphCanvas(props: GraphCanvasProps) {
  return (
    <ReactFlowProvider>
      <Canvas {...props} />
    </ReactFlowProvider>
  );
}
