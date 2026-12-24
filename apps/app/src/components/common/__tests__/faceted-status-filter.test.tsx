import { fireEvent, render, screen } from "@testing-library/react";
import { useState } from "react";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { FacetedStatusFilter } from "../faceted-status-filter";

const OPTIONS = ["Failed", "Queued", "Waiting"].map((label) => ({
  label,
  value: label.toLowerCase(),
}));

function List() {
  const [values, setValues] = useState<string[]>([]);
  return (
    <>
      <FacetedStatusFilter
        onChange={setValues}
        options={OPTIONS}
        values={values}
      />
      <output>{values.join(",")}</output>
    </>
  );
}

const option = (name: string) => screen.findByRole("option", { name });

async function openStatuses() {
  fireEvent.click(screen.getByRole("button", { name: "Filter" }));
  fireEvent.click(await screen.findByRole("option", { name: "Status" }));
}

describe("FacetedStatusFilter", () => {
  beforeAll(() => {
    // The option list measures and scrolls itself, which jsdom cannot do.
    vi.stubGlobal(
      "ResizeObserver",
      class {
        observe = vi.fn();
        unobserve = vi.fn();
        disconnect = vi.fn();
      }
    );
    Element.prototype.scrollIntoView = () => undefined;
  });

  it("takes several statuses while the menu stays open", async () => {
    render(<List />);

    await openStatuses();
    fireEvent.click(await option("Failed"));
    fireEvent.click(await option("Queued"));
    expect(screen.getByRole("status").textContent).toBe("failed,queued");

    fireEvent.click(await option("Failed"));
    expect(screen.getByRole("status").textContent).toBe("queued");
  });

  it("adds to the chosen statuses when the menu is opened again", async () => {
    render(<List />);

    await openStatuses();
    fireEvent.click(await option("Failed"));
    fireEvent.keyDown(document.activeElement ?? document.body, {
      key: "Escape",
    });
    await openStatuses();
    fireEvent.click(await option("Waiting"));
    expect(screen.getByRole("status").textContent).toBe("failed,waiting");
  });
});
