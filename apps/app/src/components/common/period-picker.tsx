import {
  ToggleGroup,
  ToggleGroupItem,
} from "@setluca/ui/components/toggle-group";

type PeriodPickerProps<Period extends string> = {
  onChange: (period: Period) => void;
  options: { label: string; value: Period }[];
  value: Period;
};

/** Which stretch of time the numbers on the page cover. */
export function PeriodPicker<Period extends string>({
  onChange,
  options,
  value,
}: PeriodPickerProps<Period>) {
  return (
    <ToggleGroup
      aria-label="Period"
      emphasis="outline"
      onValueChange={([next]) => {
        const picked = options.find((option) => option.value === next);
        if (picked) {
          onChange(picked.value);
        }
      }}
      value={[value]}
    >
      {options.map((option) => (
        <ToggleGroupItem key={option.value} value={option.value}>
          {option.label}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}
