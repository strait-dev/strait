import { expect, test } from "../../fixtures";
import { clickUntilVisible } from "../../support/navigation";

const ISSUES_URL = "https://github.com/strait-dev/strait/issues/new/choose";
const DISCUSSIONS_URL = "https://github.com/strait-dev/strait/discussions";
const DOCS_URL = "https://docs.strait.dev";

test.describe("Help dialogs", () => {
  test("feedback dialog links to GitHub issues and discussions", async ({
    page,
  }) => {
    await page.goto("/app/dashboard");
    const dialog = page.getByRole("dialog");
    await clickUntilVisible(
      page.getByRole("button", { name: "Send feedback" }),
      dialog
    );
    await expect(
      dialog.getByRole("link", { name: "Report a bug or request a feature" })
    ).toHaveAttribute("href", ISSUES_URL);
    await expect(
      dialog.getByRole("link", { name: "Share an idea in Discussions" })
    ).toHaveAttribute("href", DISCUSSIONS_URL);
  });

  test("help dialog links to the docs, discussions, and issues", async ({
    page,
  }) => {
    await page.goto("/app/dashboard");
    const dialog = page.getByRole("dialog");
    await clickUntilVisible(
      page.getByRole("button", { name: "Get help" }),
      dialog
    );
    await expect(
      dialog.getByRole("link", { name: "Read the documentation" })
    ).toHaveAttribute("href", DOCS_URL);
    await expect(
      dialog.getByRole("link", { name: "Ask a question in Discussions" })
    ).toHaveAttribute("href", DISCUSSIONS_URL);
    await expect(
      dialog.getByRole("link", { name: "Report a bug" })
    ).toHaveAttribute("href", ISSUES_URL);
  });

  test("help links open in a new tab and the dialog has no form", async ({
    page,
  }) => {
    await page.goto("/app/dashboard");
    const dialog = page.getByRole("dialog");
    await clickUntilVisible(
      page.getByRole("button", { name: "Get help" }),
      dialog
    );
    await expect(
      dialog.getByRole("link", { name: "Read the documentation" })
    ).toHaveAttribute("target", "_blank");
    await expect(dialog.getByRole("textbox")).toHaveCount(0);
  });
});
