# The public site

<https://ibm.github.io/text2sql-eval-toolkit/> is the dashboard with the
published results, served as plain files by GitHub Pages. There is no server,
database, sign-in or key behind it, so there is nothing to patch, renew or
restart.

## What it has

Everything that reads results: the benchmark overview, all five views of a
benchmark, error analysis with its filters, record details, raw JSON, the notes,
and the judge configurations. Addresses are the same as in the local dashboard,
so a link differs only in its host and path prefix.

What needs a server is not offered there: the Eval Playground, running
evaluations, the on-demand judge, sign-in, and editing a benchmark or judge
configuration. An Eval Playground address that names a record opens that
record's page instead. For the rest, run the dashboard
[locally](README.md#quick-start).

Four things are trimmed:

- Result tables stop at 200 rows. The true row count is shown.
- Agent traces are left out. The raw JSON view says so.
- Metrics whose value is text, such as the judge's explanation, are not in the
  error-analysis listing or its metric picker. A record's own page has them.
- A benchmark marked `requires_sign_in` publishes its overall scores and nothing
  else. Its details are never written, so there is nothing on the site to unlock.

## Publishing

`.github/workflows/pages.yml` publishes on every push to `main` that touches the
frontend, the package, the benchmark registry or the notes. It can also be
started by hand from the repository's Actions tab.

**To publish new results**, upload them with a tag
(`scripts/curation/upload_results_to_hub.py --revision-tag vX.Y.Z`), then change
`RESULTS_REVISION` in the workflow. The site changes when that line reaches
`main`, and reverting the line brings the old results back.

A forgotten bump keeps the old results up rather than breaking anything. A line
at the top of every page names the snapshot being shown.

A run that cannot download every benchmark's results fails and leaves the
current site up. Start it again from the Actions tab.

The repository needs **Settings → Pages → Source: GitHub Actions**, set once.

## Building it yourself

```bash
(cd dashboard && npm ci && npm run build:static)
text2sql-eval-toolkit site export --shell dashboard/dist-static --out _site
python scripts/ci/serve_pages.py _site --port 8125
```

Then open <http://127.0.0.1:8125/text2sql-eval-toolkit/>. The last command
stands in for GitHub Pages, including the parts that differ from an ordinary
file server: the path prefix, `page` answering for `page.html`, and `404.html`
for any other address.

To host it at another path, build with `SITE_BASE=/that/path/ npm run
build:static`. The host has to serve `404.html` for unknown addresses.

## How it works

`site export` runs the dashboard's own endpoint code and writes the answers as
JSON files. In the static build, `dashboard/src/lib/staticApi.ts` answers each
API request from those files, filtering and counting in the browser. The views
do not know the difference, so a change to a view needs nothing extra, unless it
adds something that needs a server. Hide that when `STATIC_SITE` is true.

A change to an **endpoint** may need the same change in `staticApi.ts`. Two
tests hold them together:

- `tests/test_static_site_golden.py` fails when the committed golden files no
  longer match what the API answers. Regenerate them with
  `python -m tests.regen_static_golden`.
- `dashboard/src/lib/staticApi.test.ts` then replays every recorded request and
  fails until the browser's answer is the same.

The Playwright link tests also run against the static build (`E2E_STATIC=1`).

GitHub Pages allows a site 1 GB. The export is about 230 MB with the 1.6.0
results, nearly all of it record details.
