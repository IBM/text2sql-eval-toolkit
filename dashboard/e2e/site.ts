/**
 * Which build the tests are running against, and where it lives.
 *
 * The static site sits under a path, so an address in a test has to say so.
 * Everything else about a link is meant to be the same in both.
 */
export const STATIC = process.env.E2E_STATIC === "1";
export const BASE = STATIC ? "/text2sql-eval-toolkit" : "";

/** An in-app path as this build serves it. Full URLs are left alone. */
export const at = (path: string): string =>
  path.startsWith("/") ? `${BASE}${path}` : path;

export const NEEDS_SERVER = "the static site has no Eval Playground";
