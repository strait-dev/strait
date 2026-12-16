import { describe, expect, it } from "vitest";
import type { CreateJobInput } from "@/hooks/api/use-jobs";
import { updateBody } from "../job-form-dialog";

const payload: CreateJobInput = {
  name: "send-email",
  description: "edited",
  endpoint_url: "https://hooks.example.com",
  max_attempts: 3,
  timeout_secs: 300,
  retry_strategy: "exponential",
  execution_mode: "http",
  queue_name: "",
  enabled: true,
};

// The form starts from the job the API returned, whose endpoint URL is only
// scheme and host. Saving any other field must leave the stored URL alone.
describe("updateBody", () => {
  it("an edit that leaves the endpoint field alone does not send the reduced URL", () => {
    const body = updateBody(payload, { description: "edited" });
    expect(body).not.toHaveProperty("endpoint_url");
    expect(body).toMatchObject({ description: "edited", name: "send-email" });
  });

  it("an endpoint the user typed is sent", () => {
    const body = updateBody(
      { ...payload, endpoint_url: "https://hooks.example.com/run?token=a" },
      { endpoint_url: "https://hooks.example.com/run?token=a" }
    );
    expect(body.endpoint_url).toBe("https://hooks.example.com/run?token=a");
  });
});
