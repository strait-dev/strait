import { render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { submitForm } from "../form-errors";

const show = (submit: () => Promise<void>) => {
  render(
    <form onSubmit={(event) => submitForm(event, submit)}>
      <input aria-label="Name" />
      <input aria-invalid="true" aria-label="Email" />
      <button type="submit">Save</button>
    </form>
  );
  screen.getByRole("button", { name: "Save" }).click();
};

describe("submitForm", () => {
  it.each([
    ["is not valid", () => Promise.resolve()],
    ["was refused", () => Promise.reject(new Error("refused"))],
  ])("moves the focus to the first field to correct when the form %s", async (_, submit) => {
    show(submit);
    await waitFor(() =>
      expect(document.activeElement).toBe(screen.getByLabelText("Email"))
    );
  });
});
