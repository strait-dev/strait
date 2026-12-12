import type { MouseEvent } from "react";
import { useCallback, useRef } from "react";

const INTERACTIVE_ROW_TARGET_SELECTOR =
  'a, button, input, select, textarea, [role="button"], [role="checkbox"], [data-no-row-click]';

function isInteractiveTarget(target: EventTarget) {
  return (
    target instanceof HTMLElement &&
    target.closest(INTERACTIVE_ROW_TARGET_SELECTOR) !== null
  );
}

/**
 * Keeps a click on a control inside a table row (a checkbox, a link, a button)
 * from also running the row click.
 *
 * Put `onClickCapture` on an element that wraps the table and pass the row
 * click handler through `guardRowClick`. The capture handler only records what
 * was clicked; it never stops the event, so the control still receives its own
 * click. A React capture handler that calls `stopPropagation` would stop the
 * event before it reaches the control and leave the checkbox unresponsive.
 */
export function useInteractiveRowClickGuard() {
  const clickedControl = useRef(false);

  const onClickCapture = useCallback((event: MouseEvent<HTMLElement>) => {
    clickedControl.current = isInteractiveTarget(event.target);
  }, []);

  const guardRowClick = useCallback(
    <Row>(handler: (row: Row) => void) =>
      (row: Row) => {
        if (!clickedControl.current) {
          handler(row);
        }
      },
    []
  );

  return { guardRowClick, onClickCapture };
}
