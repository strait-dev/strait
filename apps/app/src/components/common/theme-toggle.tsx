import { HugeiconsIcon } from "@hugeicons/react";
import { Button } from "@setluca/ui/components/button";
import { useTheme } from "next-themes";
import { useIsHydrated } from "@/hooks/use-is-hydrated";
import { MoonIcon, SunIcon } from "@/lib/icons";

const ThemeToggle = () => {
  const { theme, setTheme } = useTheme();
  const isHydrated = useIsHydrated();

  const toggleTheme = () => {
    setTheme(theme === "dark" ? "light" : "dark");
  };

  return (
    <Button
      aria-label="Toggle theme"
      onClick={toggleTheme}
      size="icon"
      variant="ghost"
    >
      {isHydrated && theme === "dark" ? (
        <HugeiconsIcon aria-hidden="true" className="size-4" icon={SunIcon} />
      ) : (
        <HugeiconsIcon aria-hidden="true" className="size-4" icon={MoonIcon} />
      )}
    </Button>
  );
};

export default ThemeToggle;
