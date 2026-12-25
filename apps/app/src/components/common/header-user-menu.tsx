import { HugeiconsIcon } from "@hugeicons/react";
import {
  Avatar,
  AvatarFallback,
  AvatarImage,
} from "@setluca/ui/components/avatar";
import { Button } from "@setluca/ui/components/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@setluca/ui/components/dropdown-menu";
import { Spinner } from "@setluca/ui/components/spinner";
import { toast } from "@setluca/ui/components/toast";
import { useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "@tanstack/react-router";
import { useState } from "react";
import { useAnalytics } from "@/hooks/analytics/use-analytics";
import { authClient } from "@/lib/auth-client";
import { LogOutIcon, SettingsOutlineIcon } from "@/lib/icons";
import { captureException, clearSentryUser } from "@/lib/sentry";
import type { AuthUser } from "@/routes/__root";

type Props = {
  user: AuthUser;
};

const HeaderUserMenu = ({ user }: Props) => {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [isSigningOut, setIsSigningOut] = useState(false);
  const { trackAuth, resetUser } = useAnalytics();

  const displayName = user.name || user.email.split("@")[0];

  const getInitials = () => {
    if (user.name) {
      const nameParts = user.name.split(" ");
      if (nameParts.length >= 2) {
        return `${nameParts[0].charAt(0)}${nameParts.at(-1)?.charAt(0)}`;
      }
      return user.name.charAt(0).toUpperCase();
    }
    return user.email.charAt(0).toUpperCase();
  };

  const handleLogout = async () => {
    setIsSigningOut(true);
    try {
      await authClient.signOut({
        fetchOptions: {
          onSuccess: async () => {
            trackAuth("LOGOUT");
            resetUser();
            clearSentryUser();
            await navigate({ to: "/login" });
            // The next person on this browser must not see cached results.
            queryClient.clear();
          },
          onError: (ctx: { error: Error & { message?: string } }) => {
            captureException(ctx.error);
            toast.error(
              "Unable to sign out. Check your connection and try again."
            );
          },
        },
      });
    } catch (error) {
      captureException(error);
      toast.error("Unable to sign out. Check your connection and try again.");
    }
    setIsSigningOut(false);
  };

  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        render={
          <Button aria-label="Open account menu" size="icon" variant="ghost" />
        }
      >
        <Avatar className="size-8">
          {user.image ? (
            <AvatarImage alt="" src={user.image} />
          ) : (
            <AvatarFallback className="text-xs">{getInitials()}</AvatarFallback>
          )}
        </Avatar>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-56" sideOffset={4}>
        <DropdownMenuGroup>
          <DropdownMenuLabel className="p-0 font-normal">
            <div className="flex items-center gap-2 px-1 py-1.5 text-left text-sm">
              <Avatar className="size-8">
                {user.image ? (
                  <AvatarImage alt="" src={user.image} />
                ) : (
                  <AvatarFallback className="text-xs">
                    {getInitials()}
                  </AvatarFallback>
                )}
              </Avatar>
              <div className="grid flex-1 text-left text-sm leading-tight">
                <span className="truncate font-medium text-sm">
                  {displayName}
                </span>
                <span className="truncate text-xs">{user.email}</span>
              </div>
            </div>
          </DropdownMenuLabel>
        </DropdownMenuGroup>
        <DropdownMenuSeparator />
        <DropdownMenuGroup>
          <DropdownMenuItem
            render={<Link preload="intent" to="/app/settings" />}
          >
            <HugeiconsIcon className="size-4" icon={SettingsOutlineIcon} />
            Account settings
          </DropdownMenuItem>
        </DropdownMenuGroup>
        <DropdownMenuSeparator />
        <DropdownMenuItem disabled={isSigningOut} onClick={handleLogout}>
          {isSigningOut ? (
            <Spinner />
          ) : (
            <HugeiconsIcon className="size-4" icon={LogOutIcon} />
          )}
          {isSigningOut ? "Signing out…" : "Sign out"}
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
};

export default HeaderUserMenu;
