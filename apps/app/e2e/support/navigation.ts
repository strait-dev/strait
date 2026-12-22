import type { Locator, Page } from "@playwright/test";
import { expect } from "../fixtures";

export const appRouteLoad = {
  timeout: 90_000,
  waitUntil: "domcontentloaded",
} as const;

/** Navigate to an app route and retry if the local dev loader drops. */
export async function gotoAndExpect(
  page: Page,
  path: string,
  locator: Locator
) {
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    await page.goto(path, appRouteLoad);
    try {
      await expect(locator).toBeVisible();
      return;
    } catch (error) {
      const retryButton = page.getByRole("button", { name: "Try again" });
      if (await retryButton.isVisible().catch(() => false)) {
        await retryButton.click();
        await expect(locator)
          .toBeVisible()
          .catch(() => undefined);
        if (await locator.isVisible().catch(() => false)) {
          return;
        }
      }
      if (attempt === 3) {
        throw error;
      }
    }
  }
}

/** Click a Base UI tab after route hydration and verify the selected state. */
export async function selectTab(page: Page, name: string) {
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    const tab = tabLocator(page, name);
    await expect(tab).toBeVisible();

    try {
      await tab.click({ force: attempt > 1, timeout: 5000 });
      await expect(tab).toHaveAttribute("aria-selected", "true", {
        timeout: 5000,
      });
      return;
    } catch (error) {
      if (attempt === 3) {
        throw error;
      }
      await page.waitForTimeout(500);
    }
  }
}

function tabLocator(page: Page, name: string) {
  const byRole = page.getByRole("tab", { name });
  const fallback = page
    .locator('[data-slot="tabs-trigger"]')
    .filter({ hasText: new RegExp(`^${escapeRegExp(name)}$`) })
    .first();

  return byRole.or(fallback).first();
}

function escapeRegExp(value: string) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/**
 * Click a control until its effect is visible. The server-rendered page is
 * clickable before React attaches its handlers, and a click in that window
 * does nothing, so one click is not proof that the step ran. A click that
 * worked slowly is not repeated: an open sheet or dialog hides the trigger.
 */
export async function clickUntilVisible(trigger: Locator, effect: Locator) {
  let clicked = false;
  await expect(async () => {
    if (!(clicked && (await effect.isVisible()))) {
      await trigger.click({ timeout: 2000 });
      clicked = true;
    }
    await expect(effect).toBeVisible({ timeout: 2000 });
  }).toPass({ timeout: 30_000 });
}

/** Check a checkbox until it reports checked, for the same hydration reason. */
export async function checkUntilChecked(checkbox: Locator) {
  await expect(async () => {
    await checkbox.click({ timeout: 2000 });
    await expect(checkbox).toBeChecked({ timeout: 2000 });
  }).toPass({ timeout: 30_000 });
}

/**
 * Fill an input until the page reacts to it. Text typed before React attaches
 * its handlers is lost, so the effect, not the fill, is what proves the step.
 */
export async function fillUntil(
  input: Locator,
  value: string,
  effect: () => Promise<void>
) {
  await expect(async () => {
    await input.fill(value);
    await effect();
  }).toPass({ timeout: 30_000 });
}
