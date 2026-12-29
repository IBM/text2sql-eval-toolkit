/**
 * Whether this build is the static site, and where it lives.
 *
 * The same sources make two builds. The normal one is served by
 * `text2sql-eval-dashboard` next to its API. The static one
 * (`npm run build:static`) is published on GitHub Pages: it has no server, so
 * it reads files written by `text2sql-eval-toolkit site export`, and it lives
 * under the repository's name rather than at the root of its host.
 */
export const STATIC_SITE: boolean = __STATIC_SITE__;

/** Where the published results live in full. */
export const RESULTS_DATASET_URL =
  "https://huggingface.co/datasets/text2sql-eval-toolkit/text2sql-eval-results";

export const REPOSITORY_URL = "https://github.com/IBM/text2sql-eval-toolkit";

/** Path the app lives under, without a trailing slash. Empty at the root. */
export const BASE_PATH: string = import.meta.env.BASE_URL.replace(/\/$/, "");

/**
 * An in-app path as the browser needs it, for an `href` or a shared link.
 *
 * The router adds the base path itself, so whatever goes to `navigate` must
 * *not* go through this.
 */
export function withBase(path: string): string {
  return path.startsWith("/") ? `${BASE_PATH}${path}` : path;
}

/** The reverse of `withBase`: an address in this app, as the router knows it. */
export function withoutBase(path: string): string {
  return path.startsWith(`${BASE_PATH}/`) ? path.slice(BASE_PATH.length) : path;
}

/** Address of an exported data file. Only meaningful on the static site. */
export function dataFileUrl(path: string): string {
  return withBase(`/data/${path}`);
}

export function benchmarkLogoUrl(filename: string): string {
  const name = encodeURIComponent(filename);
  return STATIC_SITE
    ? dataFileUrl(`logos/${name}`)
    : `/api/static/benchmarks/logos/${name}`;
}

/** Base address of the images a document references. Ends with a slash. */
export function docAssetBase(): string {
  return STATIC_SITE ? dataFileUrl("docs/assets/") : "/api/docs/assets/";
}
