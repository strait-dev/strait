import { Button } from "@setluca/ui/components/button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@setluca/ui/components/dialog";
import { Input } from "@setluca/ui/components/input";
import { Label } from "@setluca/ui/components/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@setluca/ui/components/select";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import type { LimitAction } from "@/hooks/usage/types";
import {
  projectBudgetQueryOptions,
  useSetProjectBudget,
} from "@/hooks/usage/use-project-budget";
import { formatMicroUsd } from "@/lib/format";

type ProjectBudgetDialogProps = {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  projectId: string;
  projectName: string;
};

const ProjectBudgetDialog = ({
  open,
  onOpenChange,
  projectId,
  projectName,
}: ProjectBudgetDialogProps) => {
  const { data: budget, isSuccess } = useQuery({
    ...projectBudgetQueryOptions(projectId),
    enabled: open,
  });
  const limitMicro = budget?.limit_microusd ?? 0;
  const limitAction = budget?.on_breach === "reject" ? "reject" : "notify";

  return (
    <Dialog onOpenChange={onOpenChange} open={open}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Set budget for {projectName}</DialogTitle>
          <DialogDescription>
            Set a monthly spending budget for this project. You can choose to
            reject new runs or just receive a notification when the budget is
            reached.
          </DialogDescription>
        </DialogHeader>

        {budget ? (
          <p className="text-muted-foreground text-sm">
            This month: {formatMicroUsd(budget.spent_microusd)} spent,{" "}
            {budget.percent_used.toFixed(0)}% of the budget.
          </p>
        ) : null}
        {isSuccess ? (
          <BudgetForm
            budgetAction={limitAction}
            budgetMicro={limitMicro}
            key={`${limitMicro}-${limitAction}`}
            onClose={() => onOpenChange(false)}
            projectId={projectId}
          />
        ) : null}
      </DialogContent>
    </Dialog>
  );
};

const BudgetForm = ({
  budgetMicro,
  budgetAction,
  projectId,
  onClose,
}: {
  budgetMicro: number;
  budgetAction: LimitAction;
  projectId: string;
  onClose: () => void;
}) => {
  const [budgetUsd, setBudgetUsd] = useState(
    budgetMicro > 0 ? String(budgetMicro / 1_000_000) : ""
  );
  const [action, setAction] = useState<LimitAction>(budgetAction);
  const mutation = useSetProjectBudget();

  const handleSave = () => {
    if (!budgetUsd) {
      mutation.mutate(
        { projectId, limitMicrousd: null, action },
        { onSuccess: onClose }
      );
      return;
    }
    const parsed = Number.parseFloat(budgetUsd);
    if (Number.isNaN(parsed) || !Number.isFinite(parsed) || parsed <= 0) {
      return;
    }
    const micro = Math.round(parsed * 1_000_000);
    mutation.mutate(
      { projectId, limitMicrousd: micro, action },
      { onSuccess: onClose }
    );
  };

  const handleRemove = () => {
    mutation.mutate(
      { projectId, limitMicrousd: null, action: "notify" },
      { onSuccess: onClose }
    );
  };

  return (
    <>
      <div className="space-y-4 py-4">
        <div className="space-y-2">
          <Label htmlFor="budget">Monthly budget (USD)</Label>
          <Input
            id="budget"
            min="0"
            onChange={(e) => setBudgetUsd(e.target.value)}
            placeholder="e.g. 100"
            step="1"
            type="number"
            value={budgetUsd}
          />
          <p className="text-muted-foreground text-xs">
            Leave empty to remove the budget cap.
          </p>
        </div>

        <div className="space-y-2">
          <Label>When budget is reached</Label>
          <Select
            onValueChange={(v) => {
              setAction(v === "reject" ? "reject" : "notify");
            }}
            value={action}
          >
            <SelectTrigger>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="notify">Notify only (soft cap)</SelectItem>
              <SelectItem value="reject">Reject new runs (hard cap)</SelectItem>
            </SelectContent>
          </Select>
        </div>
      </div>

      <DialogFooter>
        {budgetMicro > 0 && (
          <Button
            disabled={mutation.isPending}
            onClick={handleRemove}
            variant="ghost"
          >
            Remove budget
          </Button>
        )}
        <DialogClose render={<Button variant="outline" />}>Cancel</DialogClose>
        <Button disabled={mutation.isPending} onClick={handleSave}>
          {mutation.isPending ? "Saving..." : "Save"}
        </Button>
      </DialogFooter>
    </>
  );
};

export default ProjectBudgetDialog;
