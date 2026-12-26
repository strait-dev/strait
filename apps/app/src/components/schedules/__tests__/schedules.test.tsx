import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Schedule } from "@/hooks/api/types";
import { CodeScheduleBadge, deleteScheduleText } from "../code-schedule";
import { PauseScheduleDialog } from "../pause-schedule-dialog";
import {
  ScheduleFormDialog,
  scheduleChange,
  scheduleFields,
} from "../schedule-form-dialog";
import { LastRefusal, ScheduleStatus } from "../schedule-status";

const CODE_NAME_REFUSED = /does not start with "code:"/;
const DEPLOY_NOTICE = /The next deploy sets its time, time zone, overlap rule/;

const calls = vi.hoisted(() => ({
  create: vi.fn(),
  change: vi.fn(),
  pause: vi.fn(),
}));
vi.mock("@/hooks/api/use-schedules", () => ({
  useCreateSchedule: () => ({ mutate: calls.create, isPending: false }),
  useChangeSchedule: () => ({ mutate: calls.change, isPending: false }),
  usePauseSchedule: () => ({ mutate: calls.pause, isPending: false }),
}));
vi.mock("@/hooks/api/use-targets", () => ({
  useTargets: () => ({
    job: [{ id: "j1", name: "Send email" }],
    pipeline: [],
    workflow: [],
  }),
}));

const schedule = (over: Partial<Schedule> = {}): Schedule => ({
  id: "s1",
  project_id: "p1",
  target: { kind: "job", id: "j1" },
  name: "Nightly",
  declared_in_code: false,
  cron: "0 3 * * *",
  timezone: "",
  overlap_policy: "allow",
  payload: { all: true },
  paused_at: null,
  created_at: "2026-01-01T00:00:00Z",
  updated_at: "2026-01-01T00:00:00Z",
  next_fire_at: "2026-01-02T03:00:00Z",
  last_fired_at: null,
  last_run_id: null,
  last_refused_at: null,
  ...over,
});

const form = {
  name: " Nightly ",
  cron: " 0 3 * * * ",
  timezone: "",
  overlap: "skip" as const,
  payload: "",
};

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("the fields of a schedule", () => {
  it("are sent by their v2 names, trimmed", () => {
    expect(scheduleFields({ ...form, payload: '{"n":1}' })).toEqual({
      name: "Nightly",
      cron: "0 3 * * *",
      timezone: "",
      overlap_policy: "skip",
      payload: { n: 1 },
    });
  });

  it.each([
    [{ name: " " }, "Enter a name."],
    [{ cron: "" }, "Enter a cron expression."],
    [{ payload: "{" }, "Payload: This is not valid JSON."],
  ])("say what is wrong with %o", (change, error) => {
    expect(scheduleFields({ ...form, ...change })).toEqual({ error });
  });

  const saved = {
    name: "Nightly",
    cron: "0 3 * * *",
    timezone: "",
    overlap_policy: "allow" as const,
    payload: { all: true },
  };
  it.each([
    ["nothing", {}, {}],
    ["the cron", { cron: "0 4 * * *" }, { cron: "0 4 * * *" }],
    ["the timezone taken away", { timezone: "" }, { timezone: "" }],
    ["the payload taken away", { payload: undefined }, { payload: null }],
  ])("are sent on a change only when they changed: %s", (_, change, sent) => {
    expect(
      scheduleChange(
        schedule({ timezone: "timezone" in change ? "UTC" : "" }),
        {
          ...saved,
          ...change,
        }
      )
    ).toEqual(sent);
  });
});

describe("the schedule form", () => {
  it("makes a schedule for the chosen target", () => {
    render(<ScheduleFormDialog kinds={["job"]} onClose={vi.fn()} />);
    fireEvent.change(screen.getByLabelText("Name"), {
      target: { value: "Nightly" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));
    expect(screen.getByText("Choose what the schedule starts.")).toBeTruthy();

    fireEvent.change(screen.getByLabelText("Job"), { target: { value: "j1" } });
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));

    expect(calls.create.mock.calls[0]?.[0]).toMatchObject({
      name: "Nightly",
      target: { kind: "job", id: "j1" },
      overlap_policy: "allow",
    });
  });

  it("does not offer another target for a schedule that is there, and shows why it was refused", async () => {
    calls.change.mockImplementation((_, { onError }) =>
      onError(
        new Error(
          'API PATCH /v2/schedules/s1 failed (409): {"code":"conflict","message":"the name is taken"}'
        )
      )
    );
    render(
      <ScheduleFormDialog
        kinds={["job"]}
        onClose={vi.fn()}
        schedule={schedule()}
      />
    );

    expect(screen.queryByLabelText("Starts a")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Save schedule" }));

    expect(await screen.findByText("the name is taken")).toBeTruthy();
  });
});

describe("pausing a schedule", () => {
  it("sends the reason", () => {
    render(<PauseScheduleDialog onClose={vi.fn()} schedule={schedule()} />);
    fireEvent.change(screen.getByLabelText("Reason (optional)"), {
      target: { value: " Moving hosts " },
    });
    fireEvent.click(screen.getByRole("button", { name: "Pause schedule" }));

    expect(calls.pause.mock.calls[0]?.[0]).toEqual({
      id: "s1",
      reason: "Moving hosts",
    });
  });
});

describe("a schedule that the code declares", () => {
  const ofCode = schedule({ name: "code:nightly", declared_in_code: true });

  it("is marked, and says that a deploy creates it again", () => {
    render(<CodeScheduleBadge schedule={ofCode} />);
    expect(screen.getByText("From your code")).toBeTruthy();
    expect(deleteScheduleText(ofCode)).toContain("creates it again");
    expect(deleteScheduleText(schedule())).not.toContain("deploy");
  });

  it("can be edited, with a warning and without another name", () => {
    render(
      <ScheduleFormDialog kinds={["job"]} onClose={vi.fn()} schedule={ofCode} />
    );
    expect(screen.getByText(DEPLOY_NOTICE)).toBeTruthy();
    expect(screen.getByLabelText("Name").hasAttribute("readonly")).toBe(true);
    fireEvent.change(screen.getByLabelText("Cron"), {
      target: { value: "0 4 * * *" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Save schedule" }));
    expect(calls.change.mock.calls[0]?.[0]).toEqual({
      id: "s1",
      change: { cron: "0 4 * * *" },
    });
  });

  it("can be paused, with the same warning", () => {
    render(<PauseScheduleDialog onClose={vi.fn()} schedule={ofCode} />);
    expect(screen.getByText(DEPLOY_NOTICE)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Pause schedule" }));
    expect(calls.pause).toHaveBeenCalled();
  });

  it.each([
    ["a new schedule", undefined],
    ["a schedule of a person", schedule()],
  ])("keeps its kind of name from %s", (_, changed) => {
    render(
      <ScheduleFormDialog
        kinds={["job"]}
        onClose={vi.fn()}
        schedule={changed}
        target={{ kind: "job", id: "j1" }}
      />
    );
    expect(screen.queryByText(DEPLOY_NOTICE)).toBeNull();
    fireEvent.change(screen.getByLabelText("Name"), {
      target: { value: "code:mine" },
    });
    fireEvent.click(
      screen.getByRole("button", {
        name: changed ? "Save schedule" : "Create schedule",
      })
    );
    expect(screen.getByText(CODE_NAME_REFUSED)).toBeTruthy();
    expect(calls.create).not.toHaveBeenCalled();
    expect(calls.change).not.toHaveBeenCalled();
  });
});

describe("the status of a schedule", () => {
  it("tells a schedule that will not fire from one that is paused", () => {
    render(<ScheduleStatus schedule={schedule({ next_fire_at: null })} />);
    expect(screen.getByText("No next time")).toBeTruthy();
  });

  it.each([
    ["job_paused", "The job is paused"],
    ["queue_depth_limit", "queue depth limit"],
  ])("says why a time was refused: %s", (reason, text) => {
    render(
      <LastRefusal
        schedule={schedule({
          last_refused_at: "2026-01-01T03:00:00Z",
          last_refused_reason: reason,
        })}
      />
    );
    expect(screen.getByText(new RegExp(text))).toBeTruthy();
  });
});
