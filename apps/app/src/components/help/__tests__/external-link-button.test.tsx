import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { DISCUSSIONS_URL, DOCS_URL, ISSUES_URL } from "@/lib/project-links";
import ExternalLinkButton from "../external-link-button";

describe("ExternalLinkButton", () => {
  afterEach(cleanup);

  it("opens the page in a new tab without leaking the opener", () => {
    render(
      <ExternalLinkButton href={DOCS_URL}>Read the docs</ExternalLinkButton>
    );

    const link = screen.getByRole("link", { name: "Read the docs" });
    expect(link.getAttribute("href")).toBe(DOCS_URL);
    expect(link.getAttribute("target")).toBe("_blank");
    expect(link.getAttribute("rel")).toContain("noopener");
  });
});

describe("project links", () => {
  it("point at the public project and docs, never at a vendor inbox", () => {
    expect(DOCS_URL).toBe("https://docs.strait.dev");
    expect(
      ISSUES_URL.startsWith("https://github.com/strait-dev/strait/issues")
    ).toBe(true);
    expect(DISCUSSIONS_URL).toBe(
      "https://github.com/strait-dev/strait/discussions"
    );
  });
});
