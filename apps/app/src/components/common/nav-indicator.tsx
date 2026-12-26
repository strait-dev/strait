import { useLayoutEffect, useRef } from "react";

const ACTIVE = '[data-slot="sidebar-menu-button"][data-active]';

const openLink = (nav: Element) =>
  nav.querySelector(`${ACTIVE}[aria-current="page"]`);

/** How far the link of the open page is from the top of the menu. */
const topOf = (nav: Element) => {
  const link = openLink(nav);
  return link
    ? link.getBoundingClientRect().top - nav.getBoundingClientRect().top
    : undefined;
};

/**
 * The mark behind the page that is open. It travels to the next one with a CSS transition, which keeps moving while
 * React renders the new page. Goes first inside a positioned element that holds the links. That element gets
 * `data-indicator` once the mark is in place, and until then each link draws its own background.
 */
export function NavIndicator({ pathname }: { pathname: string }) {
  const mark = useRef<HTMLSpanElement>(null);
  const placed = useRef(false);
  const lastTop = useRef<number>(undefined);

  useLayoutEffect(() => {
    const element = mark.current;
    const nav = element?.parentElement;
    if (!(element && nav)) {
      return;
    }

    const place = (travels: boolean) => {
      const link = openLink(nav);
      if (!link) {
        placed.current = false;
        lastTop.current = undefined;
        element.style.opacity = "0";
        delete nav.dataset.indicator;
        return;
      }
      const top = topOf(nav) ?? 0;
      lastTop.current = top;
      element.style.transitionDuration = travels && placed.current ? "" : "0ms";
      element.style.height = `${link.clientHeight}px`;
      element.style.transform = `translateY(${top}px)`;
      element.style.opacity = "1";
      nav.dataset.indicator = "";
      placed.current = true;
    };

    place(pathname.length > 0);
    // A link that appears or leaves moves the ones under it, which is not a move of the person.
    // The observer also reports once at the start, when a mark that is on its way must go on.
    const observer = new ResizeObserver(() => {
      if (topOf(nav) !== lastTop.current) {
        place(false);
      }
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
