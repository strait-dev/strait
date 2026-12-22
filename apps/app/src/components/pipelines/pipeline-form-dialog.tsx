import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { Checkbox } from "@setluca/ui/components/checkbox";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@setluca/ui/components/dialog";
import { Field, FieldError, FieldLabel } from "@setluca/ui/components/field";
import { Input } from "@setluca/ui/components/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@setluca/ui/components/select";
import { Spinner } from "@setluca/ui/components/spinner";
import { Textarea } from "@setluca/ui/components/textarea";
import { toast } from "@setluca/ui/components/toast";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import type { Job, PaginatedResponse, Pipeline } from "@/hooks/api/types";
import { jobsQueryOptions } from "@/hooks/api/use-jobs";
import { useCreatePipeline } from "@/hooks/api/use-pipelines";
import { PipelineIcon } from "@/lib/icons";

type Props = {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCreated?: (pipeline: Pipeline) => void;
};

type PipelineFormState = {
  description: string;
  enabled: boolean;
  jobId: string;
  name: string;
};

export default function PipelineFormDialog({
  open,
  onOpenChange,
  onCreated,
}: Props) {
  const createPipeline = useCreatePipeline();
  const { data: jobs } = useQuery(jobsQueryOptions({ limit: 100 })) as {
    data: PaginatedResponse<Job> | undefined;
  };
  const defaultJobId = jobs?.data[0]?.id ?? "";
  const initialForm = {
    description: "",
    enabled: true,
    jobId: defaultJobId,
    name: "",
  };
  const [formUpdates, setFormUpdates] = useState<Partial<PipelineFormState>>(
    {}
  );
  const [error, setError] = useState<string | null>(null);
  const form = { ...initialForm, ...formUpdates };

  function update<K extends keyof PipelineFormState>(
    key: K,
    value: PipelineFormState[K]
  ) {
    setFormUpdates((current) => ({ ...current, [key]: value }));
  }

  function handleOpenChange(nextOpen: boolean) {
    if (nextOpen) {
      setFormUpdates({});
      setError(null);
    }
    onOpenChange(nextOpen);
  }

  async function submit() {
    const trimmedName = form.name.trim();
    if (!trimmedName) {
      setError("Name is required.");
      return;
    }
    if (!form.jobId) {
      setError("Select a job for the first pipeline step.");
      return;
    }

    setError(null);
    try {
      const pipeline = await toast.promise(
        createPipeline.mutateAsync({
          name: trimmedName,
          description: form.description.trim(),
          job_id: form.jobId,
          enabled: form.enabled,
        }),
        {
          loading: "Creating pipeline...",
          success: "Pipeline created.",
          error: "Failed to create pipeline.",
        }
      );
      onCreated?.(pipeline);
      onOpenChange(false);
    } catch {
      // toast handles the visible error.
    }
  }

  return (
    <Dialog onOpenChange={handleOpenChange} open={open}>
      <DialogContent className="max-h-[calc(100vh-2rem)] overflow-y-auto sm:max-w-xl">
        <form
          onSubmit={(event) => {
            event.preventDefault();
            submit();
          }}
        >
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2">
              <HugeiconsIcon className="size-4" icon={PipelineIcon} />
              Create pipeline
            </DialogTitle>
            <DialogDescription>
              Create a simple pipeline with one job step. Advanced step editing
              stays in the API and SDK pipeline for now.
            </DialogDescription>
          </DialogHeader>

          <div className="grid gap-4 py-4">
            <Field>
              <FieldLabel htmlFor="pipeline-name">Name</FieldLabel>
              <Input
                autoFocus
                id="pipeline-name"
                onChange={(event) => update("name", event.target.value)}
                placeholder="Onboard new account"
                value={form.name}
              />
            </Field>

            <Field>
              <FieldLabel htmlFor="pipeline-description">
                Description (optional)
              </FieldLabel>
              <Textarea
                id="pipeline-description"
                onChange={(event) => update("description", event.target.value)}
                placeholder="What does this pipeline coordinate?"
                rows={3}
                value={form.description}
              />
            </Field>

            <Field>
              <FieldLabel htmlFor="pipeline-job">First job step</FieldLabel>
              <Select
                onValueChange={(value) => update("jobId", value ?? "")}
                value={form.jobId}
              >
                <SelectTrigger id="pipeline-job">
                  <SelectValue placeholder="Select a job" />
                </SelectTrigger>
                <SelectContent>
                  {(jobs?.data ?? []).map((job) => (
                    <SelectItem key={job.id} value={job.id}>
                      {job.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </Field>

            <Field>
              <label
                className="flex items-center gap-2 text-sm"
                htmlFor="pipeline-enabled"
              >
                <Checkbox
                  checked={form.enabled}
                  id="pipeline-enabled"
                  onCheckedChange={(checked) =>
                    update("enabled", Boolean(checked))
                  }
                />
                Enabled
              </label>
            </Field>

            {error ? <FieldError>{error}</FieldError> : null}
          </div>

          <DialogFooter>
            <DialogClose render={<Button variant="secondary" />}>
              Cancel
            </DialogClose>
            <Button
              disabled={createPipeline.isPending}
              onClick={() => {
                submit().catch(() => undefined);
              }}
              type="button"
            >
              {createPipeline.isPending ? <Spinner /> : null}
              {createPipeline.isPending ? "Creating..." : "Create pipeline"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
