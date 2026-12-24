import type { GraphEdge } from "./model";

/** Left to right on a wide page, top to bottom on a phone. */
export type Direction = "right" | "down";
export type Size = { width: number; height: number };
export type Point = { x: number; y: number };
export type Box = Point & Size;

export type GraphLayout = Size & {
  boxes: Map<string, Box>;
  /** The points that each edge goes through, in pairs: from the first to the second it is straight. */
  routes: Map<string, Point[]>;
  /** The nodes of each rank in the order they are drawn, for the arrow keys. */
  ranks: string[][];
};

const RANK_GAP: Record<Direction, number> = { right: 40, down: 32 };
const NODE_GAP = 20;
/** The room that an edge takes where it passes a rank without a node of its own. */
const PASS_SIZE = 12;
/** Past this many the graph is too large to read as a whole, and its long edges go straight. */
const MOST_PASSES = 2000;
const SWEEPS = 6;

/** `along` runs from the first step to the last, and `across` over the steps side by side. */
type Cell = {
  id: string;
  rank: number;
  along: number;
  across: number;
  center: number;
  before: Cell[];
  after: Cell[];
};

function rankNodes(
  ids: readonly string[],
  edges: readonly GraphEdge[]
): Map<string, number> {
  const ranks = new Map(ids.map((id) => [id, 0]));
  const open = new Map(ids.map((id) => [id, 0]));
  const next = new Map<string, string[]>();
  for (const { source, target } of edges) {
    open.set(target, (open.get(target) ?? 0) + 1);
    next.set(source, [...(next.get(source) ?? []), target]);
  }
  const ready = ids.filter((id) => open.get(id) === 0);
  // The list grows while it is read. Steps on a circle never get ready and stay in the first rank.
  for (const id of ready) {
    for (const target of next.get(id) ?? []) {
      ranks.set(
        target,
        Math.max(ranks.get(target) ?? 0, (ranks.get(id) ?? 0) + 1)
      );
      const left = (open.get(target) ?? 0) - 1;
      open.set(target, left);
      if (left === 0) {
        ready.push(target);
      }
    }
  }
  return ranks;
}

const mean = (cells: Cell[]) =>
  cells.reduce((sum, { center }) => sum + center, 0) / cells.length;

/**
 * Puts the cells of one rank as near as they can be to where they want to be, in their order and without overlap.
 * This is the least squares answer: neighbors that would overlap move as one block to the mean of what they want.
 */
function settle(rank: Cell[], wanted: number[]) {
  const offsets: number[] = [];
  let offset = 0;
  for (const [index, cell] of rank.entries()) {
    if (index > 0) {
      offset += (rank[index - 1].across + cell.across) / 2 + NODE_GAP;
    }
    offsets.push(offset);
  }
  const blocks: { sum: number; count: number }[] = [];
  for (const [index, want] of wanted.entries()) {
    let block = { sum: want - offsets[index], count: 1 };
    let last = blocks.at(-1);
    while (last && last.sum / last.count > block.sum / block.count) {
      block = { sum: last.sum + block.sum, count: last.count + block.count };
      blocks.pop();
      last = blocks.at(-1);
    }
    blocks.push(block);
  }
  let index = 0;
  for (const { sum, count } of blocks) {
    for (let step = 0; step < count; step++) {
      rank[index].center = sum / count + offsets[index];
      index += 1;
    }
  }
}

/** Orders each rank by the middle of the neighbors it has, so that edges cross as little as they can. */
function untangle(ranks: Cell[][]) {
  for (let sweep = 0; sweep < SWEEPS; sweep++) {
    const down = sweep % 2 === 0;
    for (const rank of down ? ranks : [...ranks].reverse()) {
      const spots = new Map(
        rank.map((cell, index) => {
          const near = down ? cell.before : cell.after;
          return [cell, near.length > 0 ? mean(near) : index];
        })
      );
      rank.sort((a, b) => (spots.get(a) as number) - (spots.get(b) as number));
      for (const [index, cell] of rank.entries()) {
        cell.center = index;
      }
    }
  }
}

function straighten(ranks: Cell[][]) {
  for (const rank of ranks) {
    settle(
      rank,
      rank.map(() => 0)
    );
  }
  for (let sweep = 0; sweep < SWEEPS; sweep++) {
    const down = sweep % 2 === 0;
    for (const rank of down ? ranks : [...ranks].reverse()) {
      settle(
        rank,
        rank.map((cell) => {
          const near = down ? cell.before : cell.after;
          return near.length > 0 ? mean(near) : cell.center;
        })
      );
    }
  }
}

type Grid = {
  ranks: Cell[][];
  cells: Map<string, Cell>;
  /** The cells that each edge goes through, from its first node to its last. */
  ways: Map<string, Cell[]>;
};

/** Gives each node its rank, and each edge that passes ranks a small cell of its own in them. */
function buildGrid(
  nodes: readonly ({ id: string } & Size)[],
  edges: readonly GraphEdge[],
  direction: Direction
): Grid {
  const rankOf = rankNodes(
    nodes.map(({ id }) => id),
    edges
  );
  const cells = new Map<string, Cell>();
  const ranks: Cell[][] = [];
  const add = (id: string, rank: number, along: number, across: number) => {
    const cell: Cell = {
      id,
      rank,
      along,
      across,
      center: 0,
      before: [],
      after: [],
    };
    ranks[rank] ??= [];
    ranks[rank].push(cell);
    return cell;
  };
  for (const { id, width, height } of nodes) {
    const [along, across] =
      direction === "right" ? [width, height] : [height, width];
    cells.set(id, add(id, rankOf.get(id) ?? 0, along, across));
  }

  const forward = edges.flatMap(({ id, source, target }) => {
    const [from, to] = [cells.get(source), cells.get(target)];
    return from && to && to.rank > from.rank ? [{ id, from, to }] : [];
  });
  const passes = forward.reduce(
    (sum, { from, to }) => sum + to.rank - from.rank - 1,
    0
  );
  const ways = new Map<string, Cell[]>();
  for (const { id, from, to } of forward) {
    const between = passes > MOST_PASSES ? 0 : to.rank - from.rank - 1;
    const way = [
      from,
      ...Array.from({ length: between }, (_, step) =>
        add(`${id}@${step}`, from.rank + step + 1, 0, PASS_SIZE)
      ),
      to,
    ];
    for (const [index, cell] of way.slice(1).entries()) {
      way[index].after.push(cell);
      cell.before.push(way[index]);
    }
    ways.set(id, way);
  }
  return { ranks, cells, ways };
}

/** Places the nodes in ranks by the longest way to each, and routes the edges between them around the nodes. */
export function layoutGraph(
  nodes: readonly ({ id: string } & Size)[],
  edges: readonly GraphEdge[],
  direction: Direction
): GraphLayout {
  const right = direction === "right";
  const { ranks, cells, ways } = buildGrid(nodes, edges, direction);
  for (const rank of ranks) {
    for (const [index, cell] of rank.entries()) {
      cell.center = index;
    }
  }
  untangle(ranks);
  straighten(ranks);

  const top = Math.min(
    ...ranks.flat().map(({ center, across }) => center - across / 2)
  );
  const starts: number[] = [];
  const lengths = ranks.map((rank) =>
    Math.max(...rank.map(({ along }) => along))
  );
  let length = 0;
  for (const size of lengths) {
    starts.push(length);
    length += size + RANK_GAP[direction];
  }
  length = Math.max(length - RANK_GAP[direction], 0);
  const breadth = Math.max(
    ...ranks.flat().map(({ center, across }) => center + across / 2 - top)
  );

  const point = (along: number, across: number): Point =>
    right ? { x: along, y: across } : { x: across, y: along };
  const boxes = new Map<string, Box>();
  for (const { id, width, height } of nodes) {
    const cell = cells.get(id) as Cell;
    boxes.set(id, {
      ...point(
        starts[cell.rank] + (lengths[cell.rank] - cell.along) / 2,
        cell.center - cell.across / 2 - top
      ),
      width,
      height,
    });
  }
  const routes = new Map<string, Point[]>();
  for (const [id, way] of ways) {
    routes.set(
      id,
      way.flatMap((cell, index) => {
        const start = starts[cell.rank];
        const full = lengths[cell.rank];
        const inset = cell.along > 0 ? (full - cell.along) / 2 : 0;
        const enter = point(start + inset, cell.center - top);
        const leave = point(start + full - inset, cell.center - top);
        if (index === 0) {
          return [leave];
        }
        return index === way.length - 1 ? [enter] : [enter, leave];
      })
    );
  }
  return {
    ...(right
      ? { width: length, height: breadth }
      : { width: breadth, height: length }),
    boxes,
    routes,
    ranks: ranks.map((rank) =>
      rank.flatMap(({ id }) => (cells.has(id) ? [id] : []))
    ),
  };
}

/** An edge as a path: curves between the ranks, and straight lines where it passes one. */
export function routePath(
  points: readonly Point[],
  direction: Direction
): string {
  const [first, ...rest] = points;
  if (!first) {
    return "";
  }
  let from = first;
  let path = `M${first.x},${first.y}`;
  for (const [index, to] of rest.entries()) {
    if (index % 2 === 1) {
      path += `L${to.x},${to.y}`;
    } else if (direction === "right") {
      const middle = (from.x + to.x) / 2;
      path += `C${middle},${from.y} ${middle},${to.y} ${to.x},${to.y}`;
    } else {
      const middle = (from.y + to.y) / 2;
      path += `C${from.x},${middle} ${to.x},${middle} ${to.x},${to.y}`;
    }
    from = to;
  }
  return path;
}

export type View = { x: number; y: number; zoom: number };

/** The height of the buttons under a graph that goes down the page. */
export const BUTTON_ROW = 44;

/** The space around the graph. */
export const PADDING = 24;
/** Below this zoom a name is too small to read, so a larger graph opens on its focus instead. */
const SMALLEST_FIT = 0.8;
const FOCUS_ZOOM = 0.9;
/** The space below the last node, where the buttons are. */
const BUTTONS = 60;

export const fitZoom = (graph: Size, frame: Size) =>
  Math.min(
    (frame.width - 2 * PADDING) / graph.width,
    (frame.height - 2 * PADDING) / graph.height,
    1
  );

export const fits = (graph: Size, frame: Size) =>
  fitZoom(graph, frame) >= SMALLEST_FIT;

/** Shows the whole graph if it can be read that way, and else the part around the node to look at. */
export function viewOf(graph: Size, frame: Size, focus: Box | undefined): View {
  const whole = fits(graph, frame) || !focus;
  const zoom = whole ? fitZoom(graph, frame) : FOCUS_ZOOM;
  const place = (size: number, room: number, middle: number, end: number) => {
    const free = room - size * zoom;
    return free >= 2 * (end - PADDING) || whole
      ? free / 2
      : Math.min(Math.max(room / 2 - middle * zoom, free - end), PADDING);
  };
  return {
    x: place(
      graph.width,
      frame.width,
      focus ? focus.x + focus.width / 2 : 0,
      PADDING
    ),
    y: place(
      graph.height,
      frame.height,
      focus ? focus.y + focus.height / 2 : 0,
      BUTTONS
    ),
    zoom,
  };
}
