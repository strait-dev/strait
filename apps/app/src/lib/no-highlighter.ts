/**
 * Stands in for `shiki`, which the `CodeBlock` of `@setluca/ui` loads to color
 * code. Shiki needs WebAssembly, and the content security policy of the
 * dashboard forbids it, so it could only be downloaded and then refused.
 * `CodeBlock` shows plain text on a failure, which is what people see anyway.
 */
export const createHighlighter = (): Promise<never> =>
  Promise.reject(new Error("Code is shown without colors"));
