import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { useState } from "react";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { FacetedStatusFilter } from "../faceted-status-filter";

const OPTIONS = ["Failed", "Queued", "Waiting"].map((label) => ({
  label,
  value: label.toLowerCase(),
}));

/** A list whose filter goes through the address, which can take a moment. */
function List({ delay = 0 }: { delay?: number }) {
  const [values, setValues] = useState<string[]>([]);
  return (
    <>
      <FacetedStatusFilter
        onChange={(next) =>
          delay ? setTimeout(() => setValues(next), delay) : setValues(next)
        }
        options={OPTIONS}
        values={values}
      />
      <output>{values.join(",")}</output>
    </>
  );
}

const shown = () => screen.getByRole("status").textContent;

/** Picks an option, again if the menu was not listening yet. */
async function pick(name: string, result: string) {
  await waitFor(() => {
    if (shown() !== result) {
      fireEvent.click(screen.getByRole("option", { name }));
    }
    expect(shown()).toBe(result);
  });
}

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
    await pick("Failed", "failed");
    await pick("Queued", "failed,queued");
    await pick("Failed", "queued");
  });

  it("adds to the chosen statuses when the menu is opened again", async () => {
    render(<List />);

    await openStatuses();
    await pick("Failed", "failed");
    fireEvent.keyDown(document.activeElement ?? document.body, {
      key: "Escape",
    });
    await openStatuses();
    await pick("Waiting", "failed,waiting");
  });

  it("keeps the first of two fast picks", async () => {
    render(<List delay={50} />);

    await openStatuses();
    fireEvent.click(await screen.findByRole("option", { name: "Failed" }));
    fireEvent.click(screen.getByRole("option", { name: "Queued" }));
    await waitFor(() => expect(shown()).toBe("failed,queued"));
  });
});
