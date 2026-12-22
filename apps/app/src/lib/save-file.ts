/** Hands an answer of the server to the person as a file. */
export async function saveFile(response: Response, name: string) {
  const url = URL.createObjectURL(await response.blob());
  try {
    const link = document.createElement("a");
    link.href = url;
    link.download = name;
    link.click();
  } finally {
    URL.revokeObjectURL(url);
  }
}

const DOWNLOAD_HEADERS = [
  "Content-Type",
  "Content-Length",
  "Content-Disposition",
  "X-Content-Type-Options",
  "Cache-Control",
];

/** Passes the bytes through, without holding them in memory on the server. */
export function passDownload(answer: Response): Response {
  const headers = new Headers();
  for (const name of DOWNLOAD_HEADERS) {
    const sent = answer.headers.get(name);
    if (sent) {
      headers.set(name, sent);
    }
  }
  return new Response(answer.body, { headers });
}
