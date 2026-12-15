import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RunValue } from "@/components/dashboard/run-value";
import type { JobRun } from "@/hooks/api/types";

const mutate = vi.hoisted(() => vi.fn());
vi.mock("@/hooks/api/use-runs", () => ({
  useDownloadRunValue: () => ({ mutate, isPending: false }),
}));

const run = (over: Partial<JobRun>) => ({ id: "run-1", ...over }) as JobRun;

describe("RunValue", () => {
  afterEach(() => {
    cleanup();
    mutate.mockReset();
  });

  it("shows the size of a large value and downloads it", () => {
    render(
      <RunValue
        empty="No payload"
        maxHeight={200}
        name="payload"
        run={run({
          payload_ref: {
            key: "values/p/secret-key",
            size: 3_355_443,
            sha256: "a",
          },
        })}
      />
    );

    expect(screen.getByText("3.2 MB", { exact: false })).toBeTruthy();
    expect(screen.queryByText("secret-key", { exact: false })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Download payload" }));
    expect(mutate.mock.calls).toEqual([[{ runId: "run-1", name: "payload" }]]);
  });

  it("shows a small value and what stands for none", () => {
    render(
      <>
        <RunValue
          empty="No payload"
          maxHeight={200}
          name="payload"
          run={run({ payload: { order: 42 } })}
        />
        <RunValue
          empty="No response data"
          maxHeight={200}
          name="result"
          run={run({})}
        />
      </>
    );

    expect(document.body.textContent).toContain('"order": 42');
    expect(document.body.textContent).toContain("No response data");
    expect(
      screen.queryByRole("button", { name: "Download payload" })
    ).toBeNull();
  });
});
