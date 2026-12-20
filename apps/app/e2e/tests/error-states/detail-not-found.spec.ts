import { test } from "../../fixtures";
import {
  expectNotFoundOnLoad,
  expectNotFoundOnNavigation,
} from "../../support/not-found";

/** No row has this UUID. An address with a UUID is read as the prefixed id. */
const UNKNOWN_ID = "00000000-0000-7000-8000-000000000000";

const pages = [
  { scenario: "REST-264", list: "/app/jobs", title: "Job not found" },
  { scenario: "REST-264", list: "/app/pipelines", title: "Pipeline not found" },
  { scenario: "REST-265", list: "/app/webhooks", title: "Webhook not found" },
];

test.describe("Detail pages of what is not there", () => {
  test.describe.configure({ timeout: 120_000 });

  for (const { scenario, list, title } of pages) {
    for (const id of ["not-a-real-id", UNKNOWN_ID]) {
      test(`${scenario} ${list}/${id} on a full load`, async ({ page }) => {
        await expectNotFoundOnLoad(page, `${list}/${id}`, title);
      });

      test(`${scenario} ${list}/${id} on a client navigation`, async ({
        page,
      }) => {
        await expectNotFoundOnNavigation(page, {
          from: list,
          path: `${list}/${id}`,
          title,
        });
      });
    }
  }
});
