import type { Page } from "@playwright/test";

// webhookRow finds a subscription's row by the link to its detail page. The
// list shows the webhook URL as scheme and host only, so the URL no longer
// tells two subscriptions on the fake endpoint apart.
export function webhookRow(page: Page, id: string) {
  return page
    .getByRole("main")
    .getByRole("row")
    .filter({ has: page.locator(`a[href$="/app/webhooks/${id}"]`) });
}
