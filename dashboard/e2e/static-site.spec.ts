import { expect, test, type Page } from "@playwright/test";
import { BASE, at } from "./site";

/**
 * What only the static site has to get right. `shareable-urls.spec.ts` runs
 * against it too; this covers being served from files, under a path, with
 * nothing behind it.
 */

const BENCHMARK = "e2e_demo";
const GATED = "e2e_gated";
const PIPELINE = "wxai:openai/gpt-oss-120b-greedy-zero-shot-chatapi";

const RECORD = `/benchmark/${BENCHMARK}/pipeline/${encodeURIComponent(PIPELINE)}/record/rec-005`;

/** One address per view, each with something only the loaded view shows. */
const VIEWS: [path: string, shows: RegExp][] = [
  ["/", /Welcome to the Text2SQL Evaluation Dashboard/],
  ["/benchmarks", /Every benchmark with published results/],
  [`/benchmark/${BENCHMARK}`, /Pipeline performance by/],
  [`/insights?benchmark=${BENCHMARK}`, /Metrics Comparison/i],
  [`/compare?benchmark=${BENCHMARK}`, /Pipeline Compare/i],
  [`/compare/profile?benchmarks=${BENCHMARK}`, /Profile compare/],
  [`/errors?benchmark=${BENCHMARK}`, /Question \d+ about/],
  [RECORD, /Question 5 about/],
  ["/llm-judge", /prompt_template/],
  ["/docs", /long-form notes/],
  ["/docs/dashboard-tour", /All documentation/],
];

/** Collect everything a visitor's browser would complain about. */
function watch(page: Page) {
  const problems: string[] = [];
  const requested: string[] = [];
  page.on("console", (message) => {
    // The one failure that is expected: GitHub Pages answers a deep link with
    // the app *and* a 404 status, and the browser remarks on it.
    if (message.type() === "error" && !/status of 404/.test(message.text())) {
      problems.push(message.text());
    }
  });
  page.on("pageerror", (error) => problems.push(String(error)));
  page.on("request", (r) => requested.push(new URL(r.url()).pathname));
  page.on("response", (r) => {
    if (r.status() >= 400 && r.request().resourceType() !== "document") {
      problems.push(`${r.status()} ${r.url()}`);
    }
  });
  return { problems, requested };
}

test.describe("every view opens from a pasted address", () => {
  for (const [path, shows] of VIEWS) {
    test(path, async ({ page }) => {
      const { problems, requested } = watch(page);
      await page.goto(at(path));
      await expect(page.getByText(shows).first()).toBeVisible({ timeout: 15000 });
      await page.waitForLoadState("networkidle");
      expect(problems).toEqual([]);
      expect(requested.filter((p) => p.includes("/api/"))).toEqual([]);
    });
  }
});

test("a link in the page works when opened in a new tab", async ({ page }) => {
  // Clicks go through the router, which adds the base path itself. The
  // address in the anchor does not, and nothing but this would notice.
  for (const path of ["/", "/docs", `/benchmark/${BENCHMARK}`, "/docs/dashboard-tour"]) {
    await page.goto(at(path));
    await page.waitForLoadState("networkidle");
    const hrefs = await page.evaluate(() =>
      [...document.querySelectorAll("a[href^='/']")].map((a) => a.getAttribute("href")!)
    );
    expect(hrefs.length, path).toBeGreaterThan(0);
    expect(hrefs.filter((href) => !href.startsWith(`${BASE}/`)), path).toEqual([]);
  }
});

test("a note's links and pictures resolve", async ({ page }) => {
  await page.goto(at("/docs/dashboard-tour"));
  const picture = page.locator(".t2s-markdown img").first();
  await picture.scrollIntoViewIfNeeded();
  await expect
    .poll(() => picture.evaluate((img: HTMLImageElement) => img.naturalWidth))
    .toBeGreaterThan(0);

  await page.locator(`.t2s-markdown a[href^='${BASE}/']`).first().click();
  await expect.poll(() => new URL(page.url()).pathname).not.toContain("/docs/");
  expect(new URL(page.url()).pathname).not.toContain(`${BASE}${BASE}`);
});

test("a tab left open across a deploy reloads instead of going blank", async ({
  page,
}) => {
  await page.goto(at("/"));
  await expect(page.getByText(/Everything below is a starting point/)).toBeVisible();
  // A deploy replaces every hashed file, so this view's is gone -- until the
  // reload brings in a page that asks for the new one.
  let missing = 1;
  await page.route(/\/assets\/DocsView-.*\.js$/, (route) =>
    missing-- > 0 ? route.fulfill({ status: 404, body: "" }) : route.continue()
  );
  await page.getByRole("button", { name: "Toggle navigation menu" }).click();
  await page.getByRole("link", { name: "Docs", exact: true }).click();
  await expect(page.getByText(/long-form notes/)).toBeVisible();
  expect(new URL(page.url()).pathname).toBe(at("/docs"));
});

test("nothing is offered that needs a server", async ({ page }) => {
  const absent = async (path: string, names: RegExp[]) => {
    await page.goto(at(path));
    await page.waitForLoadState("networkidle");
    for (const name of names) {
      await expect(page.getByRole("button", { name }), `${name} on ${path}`).toHaveCount(0);
      await expect(page.getByRole("link", { name }), `${name} on ${path}`).toHaveCount(0);
    }
  };
  await absent("/", [/Playground/, /Sign in/, /My API keys/, /^Users$/]);
  await absent("/benchmarks", [/Add New Benchmark/, /^Edit/]);
  await absent(RECORD, [/Modify Query/, /Playground/]);
  await expect(page.getByText("Predicted SQL").first()).toBeVisible();
  await absent("/llm-judge", [/Save/, /New config/, /Duplicate/, /Format/, /Delete/]);
});

test("raw JSON says what was left out", async ({ page }) => {
  await page.goto(at(RECORD));
  await page.getByRole("button", { name: "View Raw JSON" }).click();
  await expect(page.getByText(/Agent traces are left out/)).toBeVisible();
  await expect(page.getByText(/"record_id"|"id": "rec-005"/)).toBeVisible();
});

test.describe("an Eval Playground link from the old dashboard", () => {
  test("opens the record it names, for the pipeline it names", async ({ page }) => {
    await page.goto(at(`/run/${BENCHMARK}/record/rec-005?pipeline=${encodeURIComponent(PIPELINE)}`));
    await expect.poll(() => page.url()).toContain(RECORD);
    await expect(page.getByText("Question 5 about").first()).toBeVisible();
  });

  test("opens the record it names when it names no pipeline", async ({ page }) => {
    await page.goto(at(`/run/${BENCHMARK}/record/rec-005`));
    await expect.poll(() => new URL(page.url()).pathname).toMatch(/\/pipeline\/.+\/record\/rec-005$/);
    await expect(page.getByText("Question 5 about").first()).toBeVisible();
  });

  test("says how to run it when it names no record", async ({ page }) => {
    await page.goto(at("/run"));
    await expect(page.getByText(/text2sql-eval-dashboard --open-browser/)).toBeVisible();
  });
});

test.describe("a benchmark that publishes only its overall scores", () => {
  test("shows them", async ({ page }) => {
    await page.goto(at(`/benchmark/${GATED}`));
    await expect(page.getByText("Overall scores only")).toBeVisible();
    await expect(page.getByText(/signed-in|sign in/i)).toHaveCount(0);
    await expect(page.locator("table tbody tr").first()).toBeVisible();
  });

  test("says its records are not published", async ({ page }) => {
    await page.goto(at(`/errors?benchmark=${GATED}`));
    await expect(page.getByText("Not published")).toBeVisible();
    await page.getByRole("button", { name: /See overall scores/ }).click();
    await expect.poll(() => new URL(page.url()).pathname).toBe(at(`/benchmark/${GATED}`));
  });
});
