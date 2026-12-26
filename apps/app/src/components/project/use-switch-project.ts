import { toast } from "@setluca/ui/components/toast";
import { useQueryClient } from "@tanstack/react-query";
import { useNavigate, useRouter } from "@tanstack/react-router";
import { useSetActiveProject } from "@/hooks/api/use-projects";

/** `/app/jobs/job_1` is a thing of one project, and `/app/jobs` is its list. */
const PAGE_OF_ONE_THING = /^(\/app\/(?!org\/|projects\/)[^/]+)\/.+/;

/**
 * Moves the person to another project. A page of one thing goes back to its list, since the other project does not have
 * that thing.
 */
export function useSwitchProject() {
  const setActiveProject = useSetActiveProject();
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const router = useRouter();

  const switchProject = async (project: { id: string; name: string }) => {
    const move = (async () => {
      await setActiveProject.mutateAsync({ projectId: project.id });
      const list = router.state.location.pathname.match(PAGE_OF_ONE_THING)?.[1];
      if (list) {
        await navigate({ to: list });
      }
      await Promise.all([queryClient.invalidateQueries(), router.invalidate()]);
    })();
    toast.promise(move, {
      loading: `Switching to ${project.name}…`,
      success: `Now in ${project.name}`,
      error: `Unable to switch to ${project.name}. Try again.`,
    });
    await move;
  };

  return { isSwitching: setActiveProject.isPending, switchProject };
}
