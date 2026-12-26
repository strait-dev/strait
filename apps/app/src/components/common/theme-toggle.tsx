import { Button } from "@setluca/ui/components/button";
import { IconCrossfade } from "@setluca/ui/components/icon-crossfade";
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
      <IconCrossfade
        alternate={SunIcon}
        icon={MoonIcon}
        showAlternate={isHydrated && theme === "dark"}
      />
    </Button>
  );
};

export default ThemeToggle;
