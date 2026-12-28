import { defineConfig, type Plugin } from "vite";
import react from "@vitejs/plugin-react-swc";

/**
 * Where the static site is served. GitHub Pages puts a repository's site under
 * the repository's name. Set SITE_BASE to host it elsewhere.
 */
const SITE_BASE = process.env.SITE_BASE ?? "/text2sql-eval-toolkit/";

/**
 * The policy the server sends as a header, for a host that sends none.
 *
 * Kept in step with `ui/middleware.py`. Two directives are missing because a
 * <meta> tag cannot carry them (`frame-ancestors`) or the site has no forms
 * (`form-action` is stricter here).
 */
const STATIC_CSP = [
  "default-src 'self'",
  "img-src 'self' data:",
  "style-src 'self' 'unsafe-inline'",
  "script-src 'self'",
  "connect-src 'self'",
  "font-src 'self' data: https://1.www.s81c.com",
  "frame-src 'none'",
  "object-src 'none'",
  "base-uri 'self'",
  "form-action 'none'",
].join("; ");

const contentSecurityPolicy: Plugin = {
  name: "static-site-csp",
  transformIndexHtml: () => [
    {
      tag: "meta",
      attrs: { "http-equiv": "Content-Security-Policy", content: STATIC_CSP },
      injectTo: "head-prepend",
    },
  ],
};

// https://vitejs.dev/config/
export default defineConfig(({ mode }) => {
  // `npm run build:static`: the site with no server. See src/lib/site.ts.
  const isStatic = mode === "static";
  return {
    base: isStatic ? SITE_BASE : "/",
    define: { __STATIC_SITE__: JSON.stringify(isStatic) },
    plugins: [react(), ...(isStatic ? [contentSecurityPolicy] : [])],
    server: {
      port: 5173,
      proxy: {
        "/api": {
          target: "http://127.0.0.1:8000",
          changeOrigin: true
        }
      }
    },
    resolve: {
      // Mermaid depends on KaTeX and the docs view uses it directly, and without
      // this the two resolve to different module instances -- two 260 KB copies
      // of the same library in the output.
      dedupe: ["katex"]
    },
    // Escape non-ASCII characters in the bundle. KaTeX's lexer has a regex range
    // that starts at U+202A, a bidi control character, and written raw it trips
    // Trojan Source scanners on every commit of dist/.
    esbuild: {
      charset: "ascii"
    },
    build: {
      outDir: isStatic ? "dist-static" : "dist"
    }
  };
});

