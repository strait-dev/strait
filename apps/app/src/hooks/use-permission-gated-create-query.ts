import { useEffect, useRef } from "react";

type NavigateForCreateQuery = (options: {
  replace: true;
  search: (previous: Record<string, unknown>) => Record<string, unknown>;
}) => void;

type PermissionGatedCreateQueryOptions = {
  canCreate: boolean;
  create: string | undefined;
  isReady: boolean;
  navigate: NavigateForCreateQuery;
  openCreateDialog: () => void;
};

export function usePermissionGatedCreateQuery({
  canCreate,
  create,
  isReady,
  navigate,
  openCreateDialog,
}: PermissionGatedCreateQueryOptions) {
  const answered = useRef(false);
  useEffect(() => {
    if (create !== "1") {
      answered.current = false;
      return;
    }
    // The address keeps the query until the navigation lands, and the page renders again before that.
    if (!isReady || answered.current) {
      return;
    }
    answered.current = true;

    if (canCreate) {
      openCreateDialog();
    }
    navigate({
      search: (prev) => ({ ...prev, create: undefined }),
      replace: true,
    });
  }, [canCreate, create, isReady, navigate, openCreateDialog]);
}
