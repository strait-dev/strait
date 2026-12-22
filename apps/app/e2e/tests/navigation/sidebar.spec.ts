import type { Page } from "@playwright/test";
import { expect, test } from "../../fixtures";

const SIDEBAR_LINKS = [
  { label: "Dashboard", path: "/app/dashboard" },
  { label: "Jobs", path: "/app/jobs" },
  { label: "Pipelines", path: "/app/pipelines" },
  { label: "Workflows", path: "/app/workflows" },
  { label: "Deployments", path: "/app/deployments" },
  { label: "Runs", path: "/app/runs" },
  { label: "Approvals", path: "/app/approvals" },
  { label: "Schedules", path: "/app/schedules" },
  { label: "Dead letters", path: "/app/dlq" },
  { label: "Events", path: "/app/events" },
  { label: "Waits", path: "/app/waits" },
  { label: "Event triggers", path: "/app/event-triggers" },
  { label: "Webhooks", path: "/app/webhooks" },
  { label: "Log drains", path: "/app/log-drains" },
  { label: "Workers", path: "/app/workers" },
  { label: "Environments", path: "/app/environments" },
  { label: "Notifications", path: "/app/notifications" },
  { label: "Audit log", path: "/app/audit-log" },
];

const sidebarLink = (page: Page, label: string, path: string) =>
  page
    .locator('[data-slot="sidebar"]')
    .first()
    .locator(`a[href="${path}"]`)
    .filter({ hasText: label });

test.describe("Sidebar Navigation", () => {
  for (const { label, path } of SIDEBAR_LINKS) {
    test(`the ${label} link opens ${path}`, async ({ page }) => {
      // Start somewhere else so the click has to change the route.
      const start = path === "/app/jobs" ? "/app/runs" : "/app/jobs";
      await page.goto(start, { waitUntil: "domcontentloaded" });

      const link = sidebarLink(page, label, path);
      await expect(link).toBeVisible();
      await link.click();

      await expect(page).toHaveURL(new RegExp(`${path}$`));
    });
  }
});
