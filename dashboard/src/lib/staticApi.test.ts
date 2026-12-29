/**
 * The static site answers exactly what the server answers.
 *
 * `__golden__/` holds a small exported site and the real API's response to a
 * list of requests about the same data. Regenerate it with
 * `python -m tests.regen_static_golden`; a Python test fails when it is stale.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { clearStaticCache, staticResponse } from "./staticApi";

const FILES = import.meta.glob<string>("./__golden__/**/*.json", {
  query: "?raw",
  import: "default",
  eager: true,
});

interface Golden {
  url: string;
  status: number;
  body: any;
}

const golden: Golden[] = JSON.parse(
  FILES["./__golden__/responses.json"]
);

/** Serve the exported files as a static host does. */
function serveFiles(input: RequestInfo | URL): Promise<Response> {
  const file = FILES[`./__golden__/exported${decodeURIComponent(String(input))}`];
  return Promise.resolve(
    file === undefined
      ? new Response("<!doctype html>", { status: 404 })
      : new Response(file, { headers: { "Content-Type": "application/json" } })
  );
}

/**
 * The two places the static site knowingly says less than the server: the
 * listing carries only numeric metrics, and a full record has no agent trace.
 */
function asPublished({ url, body }: Golden): any {
  const path = new URL(url, "http://x").pathname;
  if (path.endsWith("/errors")) {
    for (const item of body.items) {
      for (const evaluation of Object.values<any>(item.predictions)) {
        for (const [name, value] of Object.entries(evaluation)) {
          if (typeof value === "string") delete evaluation[name];
        }
      }
    }
  } else if (/\/errors\/[^/]+$/.test(path)) {
    for (const prediction of Object.values<any>(body.predictions)) {
      delete prediction.agent_trace;
    }
  }
  return body;
}

beforeEach(() => {
  clearStaticCache();
  vi.stubGlobal("fetch", vi.fn(serveFiles));
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("staticResponse", () => {
  it("has recorded answers to compare with", () => {
    expect(golden.length).toBeGreaterThan(100);
  });

  it.each(golden.map((g) => [g.url, g] as const))("%s", async (url, expected) => {
    const res = await staticResponse(url);
    const body = await res.json();
    expect(res.status).toBe(expected.status);
    if (expected.status === 200) {
      expect(body).toEqual(asPublished(structuredClone(expected)));
    } else {
      // The wording differs -- there is no server to speak of -- but the UI
      // tells a restricted benchmark from a broken one by this flag.
      expect(typeof body.detail).toBe("string");
      expect(body.sign_in_required).toBe(expected.body.sign_in_required);
    }
  });

  it("finds a record that new results have moved", async () => {
    const ask = "/api/benchmarks/demo/errors/rec-00";
    await staticResponse(ask);
    // Published while this page was open: one more record, ahead of the rest.
    const folder = "/data/benchmarks/demo";
    vi.mocked(fetch).mockImplementation(async (input) => {
      const url = String(input);
      if (url === `${folder}/records.json`) {
        const table = await (await serveFiles(url)).json();
        return Response.json({ ...table, ids: ["new", ...table.ids] });
      }
      const at = Number(url.match(/records\/(\d+)\.json$/)?.[1]);
      return at === 0
        ? Response.json({ id: "new", record: {}, frames: {} })
        : serveFiles(`${folder}/records/${at - 1}.json`);
    });
    const body = await (await staticResponse(ask)).json();
    expect(body.id).toBe("rec-00");
  });

  it("does not take an operator from the object prototype", async () => {
    const total = async (op: string) => {
      const params = new URLSearchParams({
        pipeline: "wxai:openai/model-a-greedy-zero-shot-chatapi",
        value: "1",
        op,
      });
      const res = await staticResponse(`/api/benchmarks/demo/errors?${params}`);
      return (await res.json()).total;
    };
    expect(await total("le")).toBeGreaterThan(0);
    expect(await total("constructor")).toBe(0);
  });

  it("refuses to change anything", async () => {
    const res = await staticResponse("/api/benchmarks", { method: "POST" });
    expect(res.status).toBe(403);
    expect(fetch).not.toHaveBeenCalled();
  });

  it("never asks for a restricted benchmark's records", async () => {
    const res = await staticResponse("/api/benchmarks/gated/errors");
    expect(res.status).toBe(401);
    expect(vi.mocked(fetch).mock.calls.map(([u]) => String(u))).toEqual([
      "/data/benchmarks.json",
    ]);
  });

  it("loads a shared file once", async () => {
    await staticResponse("/api/benchmarks/demo/errors?page=1&page_size=2");
    await staticResponse("/api/benchmarks/demo/errors?page=2&page_size=2");
    const urls = vi.mocked(fetch).mock.calls.map(([u]) => String(u));
    expect(urls).toEqual(["/data/benchmarks.json", "/data/benchmarks/demo/records.json"]);
  });

  it("tries again after a failed load", async () => {
    vi.mocked(fetch).mockRejectedValueOnce(new TypeError("Failed to fetch"));
    await expect(staticResponse("/api/benchmarks")).rejects.toThrow("Failed to fetch");
    expect((await staticResponse("/api/benchmarks")).status).toBe(200);
  });

  it("treats the app shell in place of a file as a missing file", async () => {
    vi.mocked(fetch).mockImplementation(async () =>
      new Response("<!doctype html>", { headers: { "Content-Type": "text/html" } })
    );
    expect((await staticResponse("/api/deployment")).status).toBe(404);
  });

  it("honors an aborted request", async () => {
    const controller = new AbortController();
    const pending = staticResponse("/api/docs", { signal: controller.signal });
    controller.abort();
    await expect(pending).rejects.toThrow();
  });
});
