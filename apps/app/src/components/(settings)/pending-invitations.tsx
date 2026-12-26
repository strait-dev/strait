import { HugeiconsIcon } from "@hugeicons/react";
import { Badge } from "@setluca/ui/components/badge";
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
  ItemTitle,
} from "@setluca/ui/components/item";
import { Spinner } from "@setluca/ui/components/spinner";
import { toast } from "@setluca/ui/components/toast";
import { useQuery } from "@tanstack/react-query";
import {
  useAcceptInvitation,
  useRejectInvitation,
  userInvitationsQueryOptions,
} from "@/hooks/auth/use-invitation";
import { CheckIcon, MailIcon, TrashIcon } from "@/lib/icons";

const PendingInvitations = () => {
  const { data: invitations, isLoading } = useQuery(
    userInvitationsQueryOptions()
  );
  const acceptInvitation = useAcceptInvitation();
  const rejectInvitation = useRejectInvitation();

  const handleAccept = async (invitationId: string) => {
    try {
      await acceptInvitation.mutateAsync(invitationId);
      toast.success("Invitation accepted");
    } catch (error) {
      toast.error(
        error instanceof Error
          ? error.message
          : "Unable to accept invitation. Try again."
      );
    }
  };

  const handleReject = async (invitationId: string) => {
    try {
      await rejectInvitation.mutateAsync(invitationId);
      toast.success("Invitation rejected.");
    } catch (error) {
      toast.error(
        error instanceof Error
          ? error.message
          : "Unable to reject invitation. Try again."
      );
    }
  };

  if (isLoading) {
    return null;
  }

  if (!invitations || invitations.length === 0) {
    return null;
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle level={2}>
          <div className="flex items-center gap-2">
            <HugeiconsIcon className="size-4" icon={MailIcon} />
            Invitations
          </div>
        </CardTitle>
        <CardDescription>Organizations that asked you to join.</CardDescription>
      </CardHeader>
      <CardContent>
        <ItemGroup>
          {invitations.map((invitation) => {
            const isAccepting =
              acceptInvitation.isPending &&
              acceptInvitation.variables === invitation.id;
            const isRejecting =
              rejectInvitation.isPending &&
              rejectInvitation.variables === invitation.id;

            return (
              <Item key={invitation.id} variant="outline">
                <ItemContent>
                  <ItemTitle>
                    {invitation.organizationName ?? "Unknown organization"}
                  </ItemTitle>
                  <ItemDescription className="flex items-center gap-2">
                    <Badge variant="outline">{invitation.role}</Badge>
                    Invited to {invitation.email}
                  </ItemDescription>
                </ItemContent>
                <ItemActions className="w-full sm:w-auto">
                  <Button
                    disabled={isRejecting || isAccepting}
                    onClick={() => handleReject(invitation.id)}
                    variant="outline"
                  >
                    {isRejecting ? (
                      <Spinner size="xs" />
                    ) : (
                      <HugeiconsIcon className="size-3" icon={TrashIcon} />
                    )}
                    Reject
                  </Button>
                  <Button
                    disabled={isAccepting || isRejecting}
                    onClick={() => handleAccept(invitation.id)}
                  >
                    {isAccepting ? (
                      <Spinner size="xs" />
                    ) : (
                      <HugeiconsIcon className="size-3" icon={CheckIcon} />
                    )}
                    Accept
                  </Button>
                </ItemActions>
              </Item>
            );
          })}
        </ItemGroup>
      </CardContent>
    </Card>
  );
};

export default PendingInvitations;
