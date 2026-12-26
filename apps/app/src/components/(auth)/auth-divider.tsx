import { FieldSeparator } from "@setluca/ui/components/field";

type AuthDividerProps = {
  label?: string;
};

const AuthDivider = ({ label = "or" }: AuthDividerProps) => (
  <FieldSeparator className="*:data-[slot=field-separator-content]:bg-background">
    {label}
  </FieldSeparator>
);

export default AuthDivider;
