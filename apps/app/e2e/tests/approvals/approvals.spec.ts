import { resolve } from "node:path";
import type { Page } from "@playwright/test";
import { ApiHelper, expect, test } from "../../fixtures";
import { readRunContext } from "../../support/run-context";
import { TestDataFactory } from "../../support/test-data";

const api = new ApiHelper();
const data = new TestDataFactory(api);

const person = (key: "userId" | "limitedUserId") => {
  const id = readRunContext()?.[key];
  if (!id) {
    throw new Error(`Global setup wrote no ${key}`);
  }
  return id;
};

const list = (page: Page) => page.getByRole("list", { name: "Approvals" });
const row = (page: Page, summary: string) =>
  list(page).getByRole("link", { name: summary });
const answer = (page: Page) => page.getByRole("region", { name: "Answer" });
const reason = (page: Page) => answer(page).getByLabel("Reason");

/** The form is disabled until the page is interactive. */
const choose = async (page: Page, verdict: "Approve" | "Reject") => {
  const option = answer(page).getByRole("radio", { name: verdict });
  await expect(option).toBeEnabled();
  await option.click();
  await expect(option).toBeChecked();
};

const open = async (page: Page, id: string) => {
  await page.goto(`/app/approvals/${id}`, { waitUntil: "domcontentloaded" });
};

const expectNoSidewaysScroll = async (page: Page) => {
  const extra = await page.evaluate(
    () =>
      document.documentElement.scrollWidth -
      document.documentElement.clientWidth
  );
  expect(extra).toBe(0);
};

test.afterEach(async () => {
  await data.cleanup.run();
});

test.describe("Approvals inbox", () => {
  test("APPR-060 shows what waits for the person, and opens it with the keyboard", async ({
    page,
  }) => {
    const mine = await data.approval("waits-for-me", {
      approvers: [person("userId")],
    });
    const other = await data.approval("waits-for-other", {
      approvers: [person("limitedUserId")],
    });

    await page.goto("/app/approvals", { waitUntil: "domcontentloaded" });

    await expect(row(page, mine.summary)).toBeVisible();
    await expect(row(page, mine.summary)).toContainText("Waiting");
    await expect(row(page, other.summary)).toBeHidden();

    await row(page, mine.summary).focus();
    await page.keyboard.press("Enter");
    await expect(page).toHaveURL(new RegExp(`/app/approvals/${mine.id}$`));
    await expect(
      page.getByRole("heading", { level: 1, name: mine.summary })
    ).toBeVisible();
  });

  test("the view picks the status and stays in the address", async ({
    page,
  }) => {
    const waiting = await data.approval("view-waiting", {
      approvers: [person("userId")],
    });
    const rejected = await data.approval("view-rejected", {
      approvers: [person("userId")],
    });
    await api.answerApproval(rejected.id, {
      by: person("userId"),
      reasonCode: "too_risky",
      verdict: "reject",
    });

    await page.goto("/app/approvals", { waitUntil: "domcontentloaded" });
    const view = page.getByLabel("Show");
    await expect(view).toBeEnabled();
    await view.selectOption({ label: "Rejected" });

    await expect(page).toHaveURL(/view=rejected/);
    await expect(row(page, rejected.summary)).toBeVisible();
    await expect(row(page, waiting.summary)).toBeHidden();

    await page.reload({ waitUntil: "domcontentloaded" });
    await expect(row(page, rejected.summary)).toBeVisible();
  });

  test("a list that cannot be read shows an error to try again from", async ({
    page,
  }) => {
    await page.goto("/app/approvals", { waitUntil: "domcontentloaded" });
    const view = page.getByLabel("Show");
    await expect(view).toBeEnabled();

    await page.route("**/_serverFn/**", (route) => route.abort());
    await view.selectOption({ label: "Canceled" });
    const retry = page.getByRole("button", { name: /^(Try again|Retry)$/ });
    await expect(retry).toBeVisible({ timeout: 20_000 });

    await page.unroute("**/_serverFn/**");
    await retry.click();
    await expect(page.getByText("No approvals here")).toBeVisible();
  });
});

test.describe("Answering an approval", () => {
  test("asks for an answer and a reason that fits it", async ({ page }) => {
    const approval = await data.approval("needs-reason", {
      approvers: [person("userId")],
    });
    await open(page, approval.id);

    const send = answer(page).getByRole("button", { name: "Send answer" });
    await expect(send).toBeEnabled();
    await send.click();
    await expect(answer(page)).toContainText("Choose approve or reject.");

    await choose(page, "Approve");
    await expect(
      reason(page).getByRole("option", { name: "Too risky" })
    ).toHaveCount(0);

    await choose(page, "Reject");
    await answer(page).getByRole("button", { name: "Reject" }).click();
    await expect(answer(page)).toContainText("Choose a reason.");
    await expect(reason(page)).toBeFocused();
    await reason(page).selectOption({ label: "Too risky" });
    await expect(answer(page)).not.toContainText("Choose a reason.");
  });

  test("works with the keyboard alone", async ({ page }) => {
    const approval = await data.approval("keyboard", {
      approvers: [person("userId")],
    });
    await open(page, approval.id);

    const approve = answer(page).getByRole("radio", { name: "Approve" });
    const reject = answer(page).getByRole("radio", { name: "Reject" });
    await expect(approve).toBeEnabled();
    await approve.focus();
    await page.keyboard.press("ArrowDown");
    await expect(reject).toBeChecked();
    await page.keyboard.press("Tab");
    await expect(reason(page)).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(answer(page).getByLabel("Note (optional)")).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(
      answer(page).getByRole("button", { name: "Reject" })
    ).toBeFocused();
  });

  test("APPR-024 who asked may reject and not approve", async ({ page }) => {
    const approval = await data.approval("own-request", {
      approvers: [person("userId")],
      requestedBy: person("userId"),
    });
    await open(page, approval.id);

    await expect(
      answer(page).getByRole("radio", { name: "Reject" })
    ).toBeEnabled();
    await expect(
      answer(page).getByRole("radio", { name: "Approve" })
    ).toBeDisabled();
    await expect(answer(page)).toContainText(
      "Somebody else has to approve it."
    );
  });

  test("REST-095 an answer that is too late shows the one that stands", async ({
    page,
  }) => {
    const approval = await data.approval("answered-first", {
      approvers: [person("userId"), person("limitedUserId")],
    });
    await open(page, approval.id);
    await choose(page, "Approve");
    await reason(page).selectOption({ index: 1 });

    await api.answerApproval(approval.id, {
      by: person("limitedUserId"),
      note: "The amount is wrong.",
      reasonCode: "wrong_input",
      verdict: "reject",
    });
    await answer(page).getByRole("button", { name: "Approve" }).click();

    await expect(answer(page)).toContainText("Your answer was not saved.");
    await expect(answer(page)).toContainText("Rejected by");
    await expect(answer(page)).toContainText("Wrong input");
    await expect(answer(page)).toContainText("The amount is wrong.");
    await expect(answer(page).getByRole("radio")).toHaveCount(0);
    await expect(answer(page)).toBeFocused();
  });

  test("an answer of somebody else shows up on an open page", async ({
    page,
  }) => {
    const approval = await data.approval("answered-meanwhile", {
      approvers: [person("userId")],
    });
    await open(page, approval.id);
    await expect(
      answer(page).getByRole("radio", { name: "Approve" })
    ).toBeEnabled();

    await api.answerApproval(approval.id, {
      by: person("limitedUserId"),
      reasonCode: "approved_after_review",
      verdict: "approve",
    });

    await expect(answer(page)).toContainText("Approved by", {
      timeout: 20_000,
    });
    await expect(answer(page).getByRole("radio")).toHaveCount(0);
  });

  test("an answer that did not reach the server keeps the form", async ({
    page,
  }) => {
    const approval = await data.approval("lost-answer", {
      approvers: [person("userId")],
    });
    await open(page, approval.id);
    await choose(page, "Reject");
    await reason(page).selectOption({ label: "Too risky" });
    await answer(page).getByLabel("Note (optional)").fill("Wrong customer");

    await page.route("**/_serverFn/**", (route) =>
      route.request().method() === "POST" ? route.abort() : route.continue()
    );
    await answer(page).getByRole("button", { name: "Reject" }).click();

    await expect(answer(page).getByRole("alert")).toContainText(
      "Your answer was not saved. Try again."
    );
    await expect(reason(page)).toHaveValue("too_risky");
    await expect(answer(page).getByLabel("Note (optional)")).toHaveValue(
      "Wrong customer"
    );
  });
});

test.describe("Approvals on a phone", () => {
  test.use({ viewport: { width: 390, height: 844 } });

  test("the inbox and the form fit the width", async ({ page }) => {
    const summary = `${data.name("phone")} ${"Refund the order of the customer ".repeat(5)}${"x".repeat(80)}`;
    const approval = await data.approval("phone", {
      approvers: [person("userId")],
      summary,
    });

    await page.goto("/app/approvals", { waitUntil: "domcontentloaded" });
    await expect(row(page, summary)).toBeVisible();
    await expectNoSidewaysScroll(page);

    await open(page, approval.id);
    await choose(page, "Reject");
    await expectNoSidewaysScroll(page);
  });
});

test.describe("Approvals of a person who may not answer", () => {
  test.use({
    storageState: resolve(process.cwd(), "playwright/.auth/limited-user.json"),
  });

  test("APPR-019 somebody else's approval is not listed and not found", async ({
    page,
  }) => {
    const approval = await data.approval("hidden", {
      approvers: [person("userId")],
    });

    await page.goto("/app/approvals?view=all", {
      waitUntil: "domcontentloaded",
    });
    await expect(page.getByLabel("Show")).toBeEnabled();
    await expect(page.getByText(approval.summary)).toHaveCount(0);

    await open(page, approval.id);
    await expect(page.getByText("Approval not found")).toBeVisible();
  });

  test("who asked can follow it and has no form", async ({ page }) => {
    const approval = await data.approval("followed", {
      approvers: [person("userId")],
      requestedBy: person("limitedUserId"),
    });
    await open(page, approval.id);

    await expect(answer(page)).toContainText("Waiting for somebody else");
    await expect(answer(page).getByRole("radio")).toHaveCount(0);
  });
});
