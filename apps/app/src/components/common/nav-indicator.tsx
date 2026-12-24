import { useLayoutEffect, useRef } from "react";

const ACTIVE = '[data-slot="sidebar-menu-button"][data-active]';

/**
 * The mark behind the page that is open. It travels to the next one with a CSS transition, which keeps moving while
 * React renders the new page. Goes first inside a positioned element that holds the links. That element gets
 * `data-indicator` once the mark is in place, and until then each link draws its own background.
 */
export function NavIndicator({ pathname }: { pathname: string }) {
  const mark = useRef<HTMLSpanElement>(null);
  const placed = useRef(false);

  useLayoutEffect(() => {
    const element = mark.current;
    const nav = element?.parentElement;
    if (!(element && nav)) {
      return;
    }

    const place = (travels: boolean) => {
      const link = nav.querySelector(`${ACTIVE}[aria-current="page"]`);
      if (!link) {
        placed.current = false;
        element.style.opacity = "0";
        delete nav.dataset.indicator;
        return;
      }
      const top =
        link.getBoundingClientRect().top - nav.getBoundingClientRect().top;
      element.style.transitionDuration = travels && placed.current ? "" : "0ms";
      element.style.height = `${link.clientHeight}px`;
      element.style.transform = `translateY(${top}px)`;
      element.style.opacity = "1";
      nav.dataset.indicator = "";
      placed.current = true;
    };

    place(pathname.length > 0);
    // A link that appears or leaves moves the ones under it, which is not a move of the person.
    let isFirst = true;
    const observer = new ResizeObserver(() => {
      if (!isFirst) {
        place(false);
      }
      isFirst = false;
    });
    observer.observe(nav);
    return () => observer.disconnect();
  }, [pathname]);

  return (
    <span
      aria-hidden="true"
      className="pointer-events-none absolute inset-x-2 top-0 rounded-lg bg-sidebar-active opacity-0 transition-transform duration-(--duration-base) ease-out"
      ref={mark}
    />
  );
}
