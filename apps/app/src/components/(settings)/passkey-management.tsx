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
import {
  passkeysQueryOptions,
  useAddPasskey,
  useDeletePasskey,
} from "@/hooks/auth/use-account";
import { KeyIcon, TrashIcon } from "@/lib/icons";

const formatDate = (date: string | Date | null) => {
  if (!date) {
    return "Unknown";
  }
  return new Date(date).toLocaleDateString("en-US", {
    year: "numeric",
    month: "short",
    day: "numeric",
  });
};

const PasskeyManagement = () => {
  const { data: passkeys = [], isLoading } = useQuery(passkeysQueryOptions());
  const addPasskey = useAddPasskey();
  const deletePasskey = useDeletePasskey();

  const handleAdd = async () => {
    try {
      await addPasskey.mutateAsync();
      toast.success("Passkey added.");
    } catch (error) {
      toast.error(
        error instanceof Error
          ? error.message
          : "Unable to add passkey. Try again."
      );
    }
  };

  const handleDelete = async (id: string) => {
    try {
      await deletePasskey.mutateAsync(id);
      toast.success("Passkey removed.");
    } catch (error) {
      toast.error(
        error instanceof Error
          ? error.message
          : "Unable to remove passkey. Try again."
      );
    }
  };

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <CardTitle level={2}>Passkeys</CardTitle>
            <CardDescription>
              Sign in with your fingerprint, your face or a security key.
            </CardDescription>
          </div>
          <Button
            disabled={addPasskey.isPending}
            onClick={handleAdd}
            variant="outline"
          >
            {addPasskey.isPending ? (
              <Spinner size="xs" />
            ) : (
              <HugeiconsIcon className="size-3" icon={KeyIcon} />
            )}
            Add passkey
          </Button>
        </div>
      </CardHeader>
      <CardContent>
        {isLoading && (
          <div className="flex items-center gap-2 text-muted-foreground text-sm">
            <Spinner />
            Loading passkeys…
          </div>
        )}
        {!isLoading && passkeys.length === 0 && (
          <p className="text-muted-foreground text-sm">
            No passkeys yet. Add one to sign in without a password.
          </p>
        )}
        {!isLoading && passkeys.length > 0 && (
          <ItemGroup>
            {passkeys.map((passkey) => {
              const isDeleting =
                deletePasskey.isPending &&
                deletePasskey.variables === passkey.id;

              return (
                <Item key={passkey.id} variant="outline">
                  <ItemMedia variant="icon">
                    <HugeiconsIcon
                      className="size-4 text-muted-foreground"
                      icon={KeyIcon}
                    />
                  </ItemMedia>
                  <ItemContent>
                    <ItemTitle>{passkey.name ?? "Passkey"}</ItemTitle>
                    <ItemDescription>
                      Added {formatDate(passkey.createdAt)}
                    </ItemDescription>
                  </ItemContent>
                  <ItemActions>
                    <Button
                      disabled={isDeleting}
                      onClick={() => handleDelete(passkey.id)}
                      variant="outline"
                    >
                      {isDeleting ? (
                        <Spinner size="xs" />
                      ) : (
                        <HugeiconsIcon className="size-3" icon={TrashIcon} />
                      )}
                      Remove
                    </Button>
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

export default PasskeyManagement;
