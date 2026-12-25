/** An empty cell. It is quiet, so that the cells with a value stand out. */
export const Nothing = () => (
  <span className="text-muted-foreground/60">
    <span aria-hidden="true">-</span>
    <span className="sr-only">None</span>
  </span>
);
