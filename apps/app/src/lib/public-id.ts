/**
 * The public form of an id: the kind of thing, then the UUID in 26 characters,
 * as in `run_01k...`. The API answers with this form, and the dashboard stores
 * and sends it. An id that was stored or bookmarked before is a bare UUID, so
 * it is read here and turned into the public form.
 *
 * Only a UUID of version 7 has a public form. Any other text stays as it is,
 * such as the id of a person or of an organization.
 */

type IdPrefix =
  | "apr"
  | "env"
  | "job"
  | "pipe"
  | "prj"
  | "role"
  | "run"
  | "sched"
  | "wf"
  | "whd"
  | "whsub";

const ALPHABET = "0123456789abcdefghjkmnpqrstvwxyz";
const SUFFIX_LENGTH = 26;
const BASE = 32n;
const UUID_HEX_LENGTH = 32;
/** 26 characters hold 130 bits, so the first one never goes past 7. */
const SUFFIX = /^[0-7][0-9a-hjkmnp-tv-z]{25}$/;
const UUID_V7 =
  /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const UUID_GROUPS = /^(.{8})(.{4})(.{4})(.{4})(.{12})$/;

export function publicId(prefix: IdPrefix, id: string): string {
  if (!UUID_V7.test(id)) {
    return id;
  }
  let bits = BigInt(`0x${id.replaceAll("-", "")}`);
  let suffix = "";
  while (suffix.length < SUFFIX_LENGTH) {
    suffix = ALPHABET[Number(bits % BASE)] + suffix;
    bits /= BASE;
  }
  return `${prefix}_${suffix}`;
}

/** The UUID in a public id of one kind. Undefined for any other text. */
export function uuidOf(prefix: string, id: string): string | undefined {
  const suffix = id.startsWith(`${prefix}_`) ? id.slice(prefix.length + 1) : "";
  if (!SUFFIX.test(suffix)) {
    return;
  }
  let bits = 0n;
  for (const character of suffix) {
    bits = bits * BASE + BigInt(ALPHABET.indexOf(character));
  }
  const uuid = bits
    .toString(16)
    .padStart(UUID_HEX_LENGTH, "0")
    .replace(UUID_GROUPS, "$1-$2-$3-$4-$5");
  return UUID_V7.test(uuid) ? uuid : undefined;
}

/** The forms that the dashboard database can hold for one project. */
export function storedProjectIds(id: string): string[] {
  const current = publicId("prj", id);
  const bare = uuidOf("prj", current);
  return bare ? [current, bare] : [current];
}

const TARGET_PREFIXES = {
  job: "job",
  pipeline: "pipe",
  workflow: "wf",
} as const;

/** The target in the address of a list, which an old bookmark has as a UUID. */
export function withPublicTarget<
  Search extends { kind?: keyof typeof TARGET_PREFIXES; target?: string },
>(search: Search): Search {
  const { kind, target } = search;
  return kind && target
    ? { ...search, target: publicId(TARGET_PREFIXES[kind], target) }
    : search;
}

/**
 * The `params` of a page whose address ends with the id of one thing. It reads
 * an address with the UUID too, so that an old bookmark still opens.
 */
export const idParams = (prefix: IdPrefix) => ({
  parse: ({ id }: { id: string }) => ({ id: publicId(prefix, id) }),
  stringify: ({ id }: { id: string }) => ({ id }),
});
