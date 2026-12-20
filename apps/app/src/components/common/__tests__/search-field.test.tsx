import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { SearchField } from "../search-field";

const box = () => screen.getByLabelText<HTMLInputElement>("Search");
const type = (value: string) => fireEvent.change(box(), { target: { value } });

describe("SearchField", () => {
  afterEach(cleanup);

  it("keeps what is typed until the address has it", () => {
    const onQueryChange = vi.fn();
    const field = (query?: string) => (
      <SearchField
        onQueryChange={onQueryChange}
        placeholder="Search runs"
        query={query}
      />
    );
    const { rerender } = render(field());

    type("a");
    type("ab");
    expect(box().value).toBe("ab");
    // The navigation of the first letter lands after the second was typed.
    rerender(field("a"));
    expect(box().value).toBe("ab");
    rerender(field("ab"));
    expect(box().value).toBe("ab");

    // After that the address leads, as with the back button.
    rerender(field());
    expect(box().value).toBe("");
  });

  it("takes an emptied box out of the address", () => {
    const onQueryChange = vi.fn();
    render(
      <SearchField onQueryChange={onQueryChange} placeholder="" query="run" />
    );
    type("");
    expect(onQueryChange).toHaveBeenCalledWith(undefined);
    expect(box().value).toBe("");
  });
});
