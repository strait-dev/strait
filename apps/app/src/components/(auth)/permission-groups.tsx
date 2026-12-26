import type { BadgeProps } from "@setluca/ui/components/badge";
import { Badge } from "@setluca/ui/components/badge";
import { SCOPE_DESCRIPTIONS, type ScopeLevel } from "@/lib/oauth-scopes";

type Group = ScopeLevel | "other";

const GROUPS: {
  id: Group;
  label: string;
  variant: NonNullable<BadgeProps["variant"]>;
}[] = [
  { id: "account", label: "Your account", variant: "secondary-light" },
  { id: "read", label: "Read", variant: "info-light" },
  { id: "write", label: "Write", variant: "warning-light" },
  { id: "admin", label: "Admin", variant: "destructive-light" },
  { id: "other", label: "Other", variant: "secondary-light" },
];

/** Every permission of the list in plain words. One without words shows its own name. */
const PermissionGroups = ({
  permissions,
  compact = false,
}: {
  permissions: string[];
  compact?: boolean;
}) => (
  <div className="flex flex-col gap-2.5">
    {GROUPS.map(({ id, label, variant }) => {
      const names = permissions.filter(
        (name) => (SCOPE_DESCRIPTIONS[name]?.level ?? "other") === id
      );
      if (names.length === 0) {
        return null;
      }
      return (
        <div key={id}>
          <Badge radius="md" size="xs" variant={variant}>
            {label}
          </Badge>
          <ul
            className={
              compact
                ? "mt-1.5 grid grid-cols-2 gap-x-3 gap-y-1 pl-1"
                : "mt-1.5 flex flex-col gap-1.5 pl-1"
            }
          >
            {names.map((name) => {
              const info = SCOPE_DESCRIPTIONS[name];
              return (
                <li className="flex flex-col text-sm" key={name}>
                  <span className="break-words text-foreground">
                    {info?.label ?? name}
                  </span>
                  {info && !compact ? (
                    <span className="text-muted-foreground text-xs">
                      {info.description}
                    </span>
                  ) : null}
                </li>
              );
            })}
          </ul>
        </div>
      );
    })}
  </div>
);

export default PermissionGroups;
