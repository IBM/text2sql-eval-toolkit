const KEY = "t2s-chunk-reload";
const QUIET_MS = 60_000;

/**
 * Reload when a view's code is gone from the server.
 *
 * Views load on demand from files named after their contents, and a deploy
 * replaces them all. A tab opened before the deploy then asks for a file that
 * no longer exists, and without this the page goes blank. A reload picks up the
 * new version at the same address.
 *
 * Once a minute at most: if the file is missing for another reason, reloading
 * would not bring it back.
 */
export function reloadOnMissingChunk(
  reload: () => void = () => window.location.reload()
): void {
  window.addEventListener("vite:preloadError", () => {
    try {
      const last = Number(sessionStorage.getItem(KEY) ?? 0);
      if (Date.now() - last < QUIET_MS) return;
      sessionStorage.setItem(KEY, String(Date.now()));
    } catch {
      // Without storage there is no way to tell a first try from a loop.
      return;
    }
    reload();
  });
}
