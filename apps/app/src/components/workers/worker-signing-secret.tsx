import { Field, FieldLabel } from "@setluca/ui/components/field";
import {
  NativeSelect,
  NativeSelectOption,
} from "@setluca/ui/components/native-select";
import { useQuery } from "@tanstack/react-query";
import { useId, useState } from "react";
import { DocsLink } from "@/components/common/docs-link";
import { SigningSecretCard } from "@/components/common/signing-secret-card";
import { environmentsQueryOptions } from "@/hooks/api/use-environments";
import {
  useDeleteWorkerSigningSecret,
  useRotateWorkerSigningSecret,
  workerSigningSecretQueryOptions,
} from "@/hooks/api/use-workers";

/** The secret that signs the workflow calls to the workers of one environment. */
export function WorkerSigningSecret({ canChange }: { canChange: boolean }) {
  const [environment, setEnvironment] = useState("");
  const selectId = useId();
  const { data: environments } = useQuery({
    ...environmentsQueryOptions(),
    throwOnError: false,
  });
  const secret = useQuery({
    ...workerSigningSecretQueryOptions(environment),
    throwOnError: false,
  });
  const rotate = useRotateWorkerSigningSecret(environment);
  const remove = useDeleteWorkerSigningSecret(environment);
  return (
    <SigningSecretCard
      canChange={canChange}
      description={
        <>
          Signs the workflow calls to your workers. Choose the environment of
          the API key that they connect with, and set the secret on them as{" "}
          <code className="type-id">STRAIT_WORKER_SIGNING_SECRET</code>.{" "}
          <DocsLink path="/guides/private-workers#sign-workflow-calls">
            Sign workflow calls
          </DocsLink>
        </>
      }
      name="signing secret"
      none="There is no secret yet, so workflow calls to these workers are not signed."
      remove={{
        mutate: () => remove.mutate(),
        isPending: remove.isPending,
        description:
          "Strait stops signing at once. Workers that require a signature refuse every workflow call from then on.",
      }}
      rotate={rotate}
      scope={environment}
      secret={secret}
      signed="each call"
      title="Signing secret of your workers"
    >
      <Field>
        <FieldLabel htmlFor={selectId}>Environment of the API key</FieldLabel>
        <NativeSelect
          className="w-full sm:w-72"
          // The answer to a change must find the secret that it is about.
          disabled={rotate.isPending || remove.isPending}
          id={selectId}
          onChange={(event) => setEnvironment(event.target.value)}
          value={environment}
        >
          <NativeSelectOption value="">
            Keys without an environment
          </NativeSelectOption>
          {(environments?.data ?? []).map(({ id, name }) => (
            <NativeSelectOption key={id} value={id}>
              {name}
            </NativeSelectOption>
          ))}
        </NativeSelect>
      </Field>
    </SigningSecretCard>
  );
}
