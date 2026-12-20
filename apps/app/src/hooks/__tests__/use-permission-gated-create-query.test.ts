import { renderHook } from "@testing-library/react";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { usePermissionGatedCreateQuery } from "../use-permission-gated-create-query";

type Query = { canCreate?: boolean; create?: string; isReady?: boolean };

/** A page that keeps its dialog as an object, so each opening renders it again. */
function renderPage(initialProps: Query) {
  const navigate = vi.fn();
  const open = vi.fn();
  const page = renderHook(
    ({ canCreate = true, create, isReady = true }: Query) => {
      const [dialog, setDialog] = useState<{ name: string } | null>(null);
      usePermissionGatedCreateQuery({
        canCreate,
        create,
        isReady,
        navigate,
        openCreateDialog: () => {
          open();
          setDialog({ name: "create" });
        },
      });
      return dialog;
    },
    { initialProps }
  );
  return { ...page, navigate, open };
}

describe("usePermissionGatedCreateQuery", () => {
  it("opens the dialog once while the address still has the query", () => {
    const page = renderPage({ create: "1" });
    page.rerender({ create: "1" });

    expect(page.result.current).toEqual({ name: "create" });
    expect(page.open).toHaveBeenCalledTimes(1);
    expect(page.navigate).toHaveBeenCalledTimes(1);
  });

  it("opens it again when the query comes back", () => {
    const page = renderPage({ create: "1" });
    page.rerender({});
    page.rerender({ create: "1" });

    expect(page.open).toHaveBeenCalledTimes(2);
  });

  it("waits for the permissions and stays closed without one", () => {
    const page = renderPage({ create: "1", isReady: false });
    expect(page.navigate).not.toHaveBeenCalled();

    page.rerender({ create: "1", canCreate: false });
    expect(page.open).not.toHaveBeenCalled();
    expect(page.navigate).toHaveBeenCalledTimes(1);
  });
});
