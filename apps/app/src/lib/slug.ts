const NOT_IN_A_SLUG = /[^a-z0-9]+/g;
const EDGE_HYPHENS = /^-+|-+$/g;

/** A slug for the name: small letters, digits and single hyphens. */
export function slugify(name: string): string {
  return name
    .toLowerCase()
    .replace(NOT_IN_A_SLUG, "-")
    .replace(EDGE_HYPHENS, "");
}
