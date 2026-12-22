import { toast } from "@setluca/ui/components/toast";
import {
  type QueryKey,
  useMutation,
  useQueryClient,
} from "@tanstack/react-query";
import { getPostHog } from "@/lib/analytics";
import { apiFailureHint } from "@/lib/api-error-status";

type ResourceMutation<Input, Answer> = {
  /** What the analytics call it, such as `workflow_archived`. */
  event: string;
  mutate: (input: Input) => Promise<Answer>;
  /** The queries that show what changed. */
  keys: QueryKey[];
  /** Said when it worked. Left out where the page shows it another way. */
  done?: string;
  failed: string;
  /** For an answer that holds a secret, which must not stay in the cache. */
  secret?: boolean;
};

/** A change to one thing of the project: it says how it went and reads the lists again. */
export function useResourceMutation<Input, Answer>({
  event,
  mutate,
  keys,
  done,
  failed,
  secret = false,
}: ResourceMutation<Input, Answer>) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationKey: [event],
    gcTime: secret ? 0 : undefined,
    mutationFn: mutate,
    onSuccess: () => {
      if (done) {
        toast.success(done);
      }
      getPostHog()?.capture(event);
    },
    onError: (error) => {
      toast.error(failed, { description: apiFailureHint(error) });
      getPostHog()?.capture("mutation_error", {
        action: event,
        error_message: error instanceof Error ? error.message : "Unknown error",
      });
    },
    onSettled: () =>
      Promise.all(
        keys.map((queryKey) => queryClient.invalidateQueries({ queryKey }))
      ),
  });
}
