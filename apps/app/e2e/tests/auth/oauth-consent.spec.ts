import { expect, test } from "../../fixtures";

// Other apps are off unless OAUTH_APPS_ENABLED is "true", and the suite runs
// with the default.
test.describe("OAuth consent, with apps off", () => {
  for (const query of [
    "",
    "?client_id=test&scope=openid&redirect_uri=https%3A%2F%2Fapp.example%2Fcb",
  ]) {
    test(`shows not found: ${query || "no query"}`, async ({ page }) => {
      await page.goto(`/oauth/consent${query}`);
      await expect(page.getByText("Page not found")).toBeVisible({
        timeout: 10_000,
      });
      await expect(page.getByRole("button", { name: "Authorize" })).toHaveCount(
        0
      );
    });
  }

  test("the provider answers as if it did not exist", async ({ request }) => {
    for (const path of [
      "/api/auth/oauth2/authorize?client_id=test",
      "/.well-known/openid-configuration",
    ]) {
      expect((await request.get(path)).status(), path).toBe(404);
    }
    const register = await request.post("/api/auth/oauth2/register", {
      data: { redirect_uris: ["https://app.example/cb"] },
    });
    expect(register.status()).toBe(404);
  });
});
