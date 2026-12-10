import type { Page } from "@playwright/test";
import { expect } from "../fixtures";
import { appRouteLoad } from "./navigation";

type BrowserWindow = Window & {
  __TSR_ROUTER__?: {
    state: { status: string };
    navigate: (to: { to: string }) => Promise<void>;
  };
  __sameDocument?: boolean;
};

const collectUncaught = (page: Page) => {
  const uncaught: string[] = [];
  page.on("pageerror", (error) => uncaught.push(error.message));
  return uncaught;
};

/** Loads `path` and expects the page's own not-found title and no uncaught error. */
export async function expectNotFoundOnLoad(
  page: Page,
  path: string,
  title: string
) {
  const uncaught = collectUncaught(page);

  await page.goto(path, appRouteLoad);

  await expect(page.getByText(title, { exact: true })).toBeVisible();
  await page.waitForLoadState("load");
  expect(uncaught).toEqual([]);
}

/** The same for a navigation inside the running app, from `from` to `path`. */
export async function expectNotFoundOnNavigation(
  page: Page,
  { from, path, title }: { from: string; path: string; title: string }
) {
  const uncaught = collectUncaught(page);
  await page.goto(from, appRouteLoad);
  // React marks a node once it has hydrated it, and `main` after its children.
  // Navigating earlier races the hydration of the page navigated from.
  await page.waitForFunction(() => {
    const main = document.querySelector("main");
    return (
      main !== null &&
      Object.keys(main).some((key) => key.startsWith("__reactFiber")) &&
      (window as BrowserWindow).__TSR_ROUTER__?.state.status === "idle"
    );
  });

  await page.evaluate((to) => {
    const app = window as BrowserWindow;
    app.__sameDocument = true;
    app.__TSR_ROUTER__?.navigate({ to });
  }, path);

  await expect(page.getByText(title, { exact: true })).toBeVisible();
  expect(
    await page.evaluate(() => (window as BrowserWindow).__sameDocument)
  ).toBe(true);
  expect(uncaught).toEqual([]);
}
