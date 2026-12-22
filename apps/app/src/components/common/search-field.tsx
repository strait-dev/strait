import { HugeiconsIcon } from "@hugeicons/react";
import { InputWithStartIcon } from "@setluca/ui/components/input-with-start-icon";
import { useState } from "react";
import { SearchIcon } from "@/lib/icons";

type SearchFieldProps = {
  onQueryChange: (query: string | undefined) => void;
  placeholder: string;
  /** The query in the address. */
  query: string | undefined;
};

/**
 * The search box of a page that keeps its query in the address. The address
 * changes only when the navigation lands, so the box shows what was typed until
 * then. Without that a fast typist loses letters.
 */
export function SearchField({
  onQueryChange,
  placeholder,
  query = "",
}: SearchFieldProps) {
  const [typed, setTyped] = useState<string | null>(null);
  if (typed !== null && typed === query) {
    setTyped(null);
  }
  return (
    <InputWithStartIcon
      aria-label="Search"
      containerClassName="w-full max-w-[500px]"
      icon={<HugeiconsIcon icon={SearchIcon} size={16} />}
      onChange={(event) => {
        setTyped(event.target.value);
        onQueryChange(event.target.value || undefined);
      }}
      placeholder={placeholder}
      value={typed ?? query}
    />
  );
}
