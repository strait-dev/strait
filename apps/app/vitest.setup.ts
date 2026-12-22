import { Blob as NodeBlob } from "node:buffer";

// The code block loads its highlighter through Blob.stream, which jsdom does not have.
if (!("stream" in Blob.prototype)) {
  Object.defineProperty(globalThis, "Blob", { value: NodeBlob });
}
