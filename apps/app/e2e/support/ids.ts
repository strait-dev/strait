import { randomBytes } from "node:crypto";
import { uuidOf } from "../../src/lib/public-id";

/**
 * The form that the database of the API holds. Only the API writes ids with a
 * prefix, so a test that goes to the database itself needs the UUID.
 */
export function databaseId(id: string): string {
  return uuidOf(id.slice(0, id.lastIndexOf("_")), id) ?? id;
}

/** A new UUID of version 7, the only one that has a public form. */
export function newUuid(): string {
  const bytes = randomBytes(16);
  bytes.writeUIntBE(Date.now(), 0, 6);
  // The version and the variant.
  bytes[6] = 0x70 + (bytes[6] % 0x10);
  bytes[8] = 0x80 + (bytes[8] % 0x40);
  return bytes
    .toString("hex")
    .replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5");
}
