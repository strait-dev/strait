import { type Filter, Filters } from "@setluca/ui/components/filters";
import { useState } from "react";

type FacetedStatusFilterOption = {
  label: string;
  value: string;
};

type FacetedStatusFilterProps = {
  field?: string;
  label?: string;
  onChange: (values: string[]) => void;
  options: FacetedStatusFilterOption[];
  values: string[];
};

/**
 * Filters a list by one field with several values. The open menu finds the
 * filter that it edits by its id, so the id of the last pick is kept: with
 * another id the menu forgets its ticks. A pick from a menu that was opened
 * again arrives as a second filter, and joins the values of the first.
 *
 * `values` often come back through the address of the page, which takes a
 * moment. The picks are shown at once, so a fast second pick keeps the first.
 */
export function FacetedStatusFilter({
  field = "status",
  label = "Status",
  onChange,
  options,
  values,
}: FacetedStatusFilterProps) {
  const [filterId, setFilterId] = useState(field);
  const [picks, setPicks] = useState(values);
  const [seen, setSeen] = useState(values.join());
  if (seen !== values.join()) {
    setSeen(values.join());
    setPicks(values);
  }
  const filters: Filter[] =
    picks.length > 0
      ? [
          {
            field,
            id: filterId,
            operator: "is_any_of",
            values: picks,
          },
        ]
      : [];

  return (
    <Filters
      fields={[
        {
          key: field,
          label,
          options,
          type: "multiselect",
        },
      ]}
      filters={filters}
      i18n={{ addFilter: "Filter" }}
      onChange={(nextFilters) => {
        const own = nextFilters.filter((filter) => filter.field === field);
        const next = [...new Set(own.flatMap((filter) => filter.values))];
        setFilterId(own.at(-1)?.id ?? field);
        setPicks(next);
        onChange(next);
      }}
    />
  );
}
