import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@setluca/ui/components/card";
import {
  Item,
  ItemActions,
  ItemContent,
  ItemDescription,
  ItemGroup,
  ItemMedia,
  ItemTitle,
} from "@setluca/ui/components/item";
import { Spinner } from "@setluca/ui/components/spinner";
import { toast } from "@setluca/ui/components/toast";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import {
  accountsQueryOptions,
  useUnlinkAccount,
} from "@/hooks/auth/use-account";
import { authClient } from "@/lib/auth-client";
import { GlobeIcon, PipelineIcon } from "@/lib/icons";
import { captureException } from "@/lib/sentry";

const PROVIDER_LABELS: Record<string, string> = {
  google: "Google",
  github: "GitHub",
  credential: "Email & Password",
};

const LINKABLE_PROVIDERS = ["google", "github"] as const;
const PROVIDER_ICONS = {
  google: GlobeIcon,
  github: PipelineIcon,
} as const;

const LinkedAccounts = () => {
  const { data: accounts = [], isLoading } = useQuery(accountsQueryOptions());
  const unlinkAccount = useUnlinkAccount();
  const [linkingProvider, setLinkingProvider] = useState<string | null>(null);

  const linkedProviders = new Set(accounts.map((a) => a.providerId));

  const handleLink = async (provider: string) => {
    setLinkingProvider(provider);
    try {
      await authClient.linkSocial({
        provider: provider as "google" | "github",
        callbackURL: "/app/settings",
      });
    } catch (error) {
      captureException(error);
      toast.error(
        `Unable to link ${PROVIDER_LABELS[provider] ?? provider}. Try again.`
      );
      setLinkingProvider(null);
    }
  };

  const handleUnlink = async (provider: string) => {
    const remainingAccounts = accounts.filter((a) => a.providerId !== provider);
    if (remainingAccounts.length === 0) {
      toast.error(
        "You must have at least one sign-in method. Add another before unlinking."
      );
      return;
    }

    try {
      await unlinkAccount.mutateAsync(provider);
      toast.success(`${PROVIDER_LABELS[provider] ?? provider} unlinked.`);
    } catch (error) {
      toast.error(
        error instanceof Error
          ? error.message
          : `Unable to unlink ${PROVIDER_LABELS[provider] ?? provider}. Try again.`
      );
    }
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>Linked accounts</CardTitle>
        <CardDescription>Other accounts that can sign you in.</CardDescription>
      </CardHeader>
      <CardContent>
        {isLoading && (
          <div className="flex items-center gap-2 text-muted-foreground text-sm">
            <Spinner />
            Loading accounts…
          </div>
        )}
        {!isLoading && (
          <ItemGroup>
            {LINKABLE_PROVIDERS.map((provider) => {
              const isLinked = linkedProviders.has(provider);
              const isUnlinking =
                unlinkAccount.isPending && unlinkAccount.variables === provider;
              const isProcessing = linkingProvider === provider || isUnlinking;

              return (
                <Item key={provider} variant="outline">
                  <ItemMedia variant="icon">
                    <HugeiconsIcon
                      aria-hidden="true"
                      icon={PROVIDER_ICONS[provider]}
                      size={18}
                    />
                  </ItemMedia>
                  <ItemContent>
                    <ItemTitle>{PROVIDER_LABELS[provider]}</ItemTitle>
                    <ItemDescription>
                      {isLinked ? "Connected" : "Not connected"}
                    </ItemDescription>
                  </ItemContent>

                  <ItemActions>
                    {isLinked ? (
                      <Button
                        disabled={isProcessing || accounts.length <= 1}
                        onClick={() => handleUnlink(provider)}
                        variant="outline"
                      >
                        {isProcessing ? <Spinner size="xs" /> : null}
                        Unlink
                      </Button>
                    ) : (
                      <Button
                        disabled={isProcessing}
                        onClick={() => handleLink(provider)}
                        variant="outline"
                      >
                        {isProcessing ? <Spinner size="xs" /> : null}
                        Link
                      </Button>
                    )}
                  </ItemActions>
                </Item>
              );
            })}
          </ItemGroup>
        )}
      </CardContent>
    </Card>
  );
};

export default LinkedAccounts;
