/**
 * The dashboard's API, answered in the browser from exported files.
 *
 * On the static site there is no server. `text2sql-eval-toolkit site export`
 * writes what the API would have said, and this turns a request for `/api/...`
 * into a read of those files. It returns real `Response` objects, status codes
 * included, so no view knows the difference.
 *
 * Most routes are a file each. The rest -- filtering records, confusion
 * matrices, one pipeline's view of a record -- are computed here, and must give
 * exactly what the server's index gives. `staticApi.test.ts` checks that
 * against answers recorded from the real API.
 */
import { dataFileUrl } from "./site";

type Json = Record<string, any>;

/** One benchmark's records, stored by column. See `_record_table` in site_export.py. */
interface RecordTable {
  ids: string[];
  questions: (string | null)[];
  pipelines: string[];
  metrics: string[];
  /** Per pipeline: metric index to one value per record, null where absent. */
  values: Record<string, (number | boolean | null)[]>[];
  /** Per pipeline: positions of the records it made no prediction for. */
  absent: number[][];
}

/** A table plus the lookups derived from it once. */
interface Records {
  table: RecordTable;
  /** Position of the first record with a given id. */
  position: Map<string, number>;
  /** Case-folded "id" and "question" of each record. */
  searchable: [string, string][];
  absent: Set<number>[];
}

type RowCount = [total: number | null, truncated: boolean];

interface RecordFile {
  id: string;
  record: Json;
  frames: { gt: RowCount[]; predictions: Record<string, RowCount> };
}

const PREVIEW_ROWS = 200;
const MAX_PAGE_SIZE = 500;

const READ_ONLY_SESSION = {
  tier: "public",
  mode: "public",
  email: null,
  signed_in: false,
  can_run_judge: false,
  can_mutate: false,
  role: "read_only",
  can_manage_users: false,
  judge_usage: null,
};

/** Ends a request early with an error status, as `HTTPException` does. */
class ApiError extends Error {
  constructor(
    readonly status: number,
    detail: string,
    readonly extra: Json = {}
  ) {
    super(detail);
  }
}

const notFound = (detail: string) => new ApiError(404, detail);
const invalid = (detail: string) => new ApiError(422, detail);

// ---------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------

const files = new Map<string, Promise<any>>();

/** Forget what has been loaded. For tests. */
export function clearStaticCache(): void {
  files.clear();
}

/** Read an exported file, or null when there is none. */
async function readFile(path: string, cache: RequestCache = "default"): Promise<any> {
  const res = await fetch(dataFileUrl(path), { cache });
  if (res.status === 404) return null;
  if (!res.ok) throw new ApiError(res.status, `Could not load ${path}`);
  // A host that answers a missing file with the app itself, rather than a 404.
  if (!(res.headers.get("content-type") ?? "").includes("json")) return null;
  return res.json();
}

/** `readFile`, once per page load. For what many views ask for. */
function readShared(path: string, cache?: RequestCache): Promise<any> {
  let pending = cache === "reload" ? undefined : files.get(path);
  if (!pending) {
    pending = readFile(path, cache);
    files.set(path, pending);
    // A failure must not be remembered, or one dropped request breaks the
    // view until the page is reloaded.
    pending.catch(() => files.delete(path));
  }
  return pending;
}

async function requireShared(
  path: string,
  missing: string,
  cache?: RequestCache
): Promise<any> {
  const payload = await readShared(path, cache);
  if (payload === null) throw notFound(missing);
  return payload;
}

// ---------------------------------------------------------------------------
// Records
// ---------------------------------------------------------------------------

const tables = new WeakMap<RecordTable, Records>();

/**
 * Python's `str.casefold`, near enough. Upper-casing first is what makes "ß"
 * match "SS"; lower-casing one character at a time keeps the Greek final sigma
 * from depending on its position.
 */
function caseFold(text: string): string {
  return Array.from(text.toUpperCase(), (c) => c.toLowerCase()).join("");
}

async function loadRecords(benchmarkId: string, cache?: RequestCache): Promise<Records> {
  const table: RecordTable = await requireShared(
    `benchmarks/${benchmarkId}/records.json`,
    `No evaluation results are available for '${benchmarkId}' on this site.`,
    cache
  );
  let records = tables.get(table);
  if (!records) {
    const position = new Map<string, number>();
    table.ids.forEach((id, i) => {
      if (!position.has(id)) position.set(id, i);
    });
    records = {
      table,
      position,
      searchable: table.ids.map((id, i) => [
        caseFold(id),
        caseFold(table.questions[i] ?? ""),
      ]),
      absent: table.absent.map((positions) => new Set(positions)),
    };
    tables.set(table, records);
  }
  return records;
}

/** One pipeline's values for one metric, or null if either is unknown. */
function column(
  { table }: Records,
  pipeline: string,
  metric: string
): (number | null)[] | null {
  const p = table.pipelines.indexOf(pipeline);
  const m = table.metrics.indexOf(metric);
  const values = p < 0 || m < 0 ? undefined : table.values[p][String(m)];
  return values?.map((v) => (v === null ? null : Number(v))) ?? null;
}

const OPERATORS = new Map<string, (a: number, b: number) => boolean>([
  ["eq", (a, b) => a === b],
  ["ne", (a, b) => a !== b],
  ["lt", (a, b) => a < b],
  ["gt", (a, b) => a > b],
  ["le", (a, b) => a <= b],
  ["ge", (a, b) => a >= b],
]);

function intParam(params: URLSearchParams, name: string, fallback: number): number {
  const raw = params.get(name);
  if (raw === null) return fallback;
  if (!/^\d+$/.test(raw) || Number(raw) < 1) throw invalid(`${name} must be at least 1`);
  return Number(raw);
}

function boolParam(params: URLSearchParams, name: string): boolean {
  return ["true", "1", "yes", "on", "t", "y"].includes(
    (params.get(name) ?? "").toLowerCase()
  );
}

function requiredParam(params: URLSearchParams, name: string): string {
  const value = params.get(name);
  if (value === null) throw invalid(`${name} is required`);
  return value;
}

function listRecords(records: Records, params: URLSearchParams): Json {
  const { table, searchable, absent } = records;
  const page = intParam(params, "page", 1);
  const pageSize = intParam(params, "page_size", 25);
  if (pageSize > MAX_PAGE_SIZE) {
    throw invalid(`page_size must be at most ${MAX_PAGE_SIZE}`);
  }
  const pipeline = params.get("pipeline");
  const metric = params.get("metric") ?? "execution_accuracy";
  const pipeline2 = params.get("pipeline2");
  const failedOnly = boolParam(params, "failed_only");
  if (failedOnly && !pipeline) {
    throw new ApiError(400, "pipeline is required when failed_only=true");
  }

  let matches = table.ids.map((_, i) => i);

  const q = params.get("q");
  if (q) {
    const needle = caseFold(q);
    matches = matches.filter((i) => searchable[i].some((text) => text.includes(needle)));
  }

  const rawValue = params.get("value");
  if (rawValue !== null) {
    const value = rawValue.trim() === "" ? NaN : Number(rawValue);
    if (Number.isNaN(value)) throw invalid("value must be a number");
    if (pipeline) {
      const values = column(records, pipeline, metric);
      const compare = OPERATORS.get(params.get("op") ?? "eq");
      matches = matches.filter((i) => {
        const actual = values?.[i] ?? null;
        return actual !== null && compare !== undefined && compare(actual, value);
      });
    }
  }

  if (boolParam(params, "disagree") && pipeline && pipeline2) {
    const left = column(records, pipeline, metric);
    const right = column(records, pipeline2, params.get("metric2") || metric);
    matches = matches.filter((i) => {
      const a = left?.[i] ?? null;
      const b = right?.[i] ?? null;
      return a !== null && b !== null && a !== b;
    });
  }

  if (failedOnly && pipeline) {
    const accuracy = column(records, pipeline, "execution_accuracy");
    matches = matches.filter((i) => accuracy?.[i] === 0);
  }

  const start = (page - 1) * pageSize;
  return {
    items: matches.slice(start, start + pageSize).map((i) => ({
      record_id: table.ids[i],
      question: table.questions[i],
      predictions: Object.fromEntries(
        table.pipelines.flatMap((id, p) => {
          if (absent[p].has(i)) return [];
          const evaluation: Json = {};
          for (const [m, values] of Object.entries(table.values[p])) {
            if (values[i] !== null) evaluation[table.metrics[Number(m)]] = values[i];
          }
          return [[id, evaluation]];
        })
      ),
    })),
    total: matches.length,
    page,
    page_size: pageSize,
  };
}

// ---------------------------------------------------------------------------
// Confusion matrices
// ---------------------------------------------------------------------------

/**
 * How two metrics agree, record by record. Exactly 1 is a success and anything
 * else a failure; records missing either value are left out.
 */
function confusion(
  left: (number | null)[] | null,
  right: (number | null)[] | null,
  [a, b]: [string, string]
): Json & { n_valid: number } {
  const counts: Record<string, number> = {
    [`${a}0${b}0`]: 0,
    [`${a}0${b}1`]: 0,
    [`${a}1${b}0`]: 0,
    [`${a}1${b}1`]: 0,
  };
  let valid = 0;
  left?.forEach((x, i) => {
    const y = right?.[i] ?? null;
    if (x === null || y === null) return;
    counts[`${a}${x === 1 ? 1 : 0}${b}${y === 1 ? 1 : 0}`] += 1;
    valid += 1;
  });
  const agreement = valid
    ? (counts[`${a}0${b}0`] + counts[`${a}1${b}1`]) / valid
    : 0;
  return {
    counts,
    n_valid: valid,
    rates: Object.fromEntries(
      Object.entries(counts).map(([key, n]) => [key, valid ? n / valid : 0])
    ),
    agreement_rate: agreement,
    disagreement_rate: valid ? 1 - agreement : 0,
  };
}

function confusionByPipeline(
  benchmarkId: string,
  records: Records,
  params: URLSearchParams
): Json {
  const metricA = requiredParam(params, "metric_a");
  const metricB = requiredParam(params, "metric_b");
  return {
    benchmark_id: benchmarkId,
    metric_a: metricA,
    metric_b: metricB,
    per_pipeline: [...records.table.pipelines]
      .sort()
      .map((pipeline) => ({
        pipeline,
        ...confusion(
          column(records, pipeline, metricA),
          column(records, pipeline, metricB),
          ["a", "b"]
        ),
      }))
      .filter((row) => row.n_valid > 0),
  };
}

function confusionAcrossPipelines(
  benchmarkId: string,
  records: Records,
  params: URLSearchParams
): Json {
  const left = requiredParam(params, "pipeline_left");
  const right = requiredParam(params, "pipeline_right");
  const metricLeft = params.get("metric_left") ?? "execution_accuracy";
  const metricRight = params.get("metric_right") || metricLeft;
  return {
    benchmark_id: benchmarkId,
    left_id: left,
    right_id: right,
    metric_left: metricLeft,
    metric_right: metricRight,
    ...confusion(
      column(records, left, metricLeft),
      column(records, right, metricRight),
      ["left", "right"]
    ),
  };
}

// ---------------------------------------------------------------------------
// One record
// ---------------------------------------------------------------------------

/**
 * A record is found by its position in the table, and new results can move it.
 * A page opened before they were published still has the old table, so the file
 * is checked against the id asked for, and the table fetched again if it is
 * another record's.
 */
async function loadRecord(benchmarkId: string, recordId: string): Promise<RecordFile> {
  for (const cache of ["default", "reload"] as const) {
    const { position } = await loadRecords(benchmarkId, cache);
    const at = position.get(recordId);
    if (at === undefined) break;
    const file: RecordFile | null = await readFile(
      `benchmarks/${benchmarkId}/records/${at}.json`,
      cache
    );
    if (file?.id === recordId) return file;
  }
  throw notFound("Record not found");
}

/** One pipeline's view of a record, as `get_error_detail_for_pipeline` builds it. */
function recordDetail(
  { record, frames }: RecordFile,
  recordId: string,
  pipeline: string
): Json {
  const predictions: Record<string, Json> = record.predictions ?? {};
  if (!Object.hasOwn(predictions, pipeline)) {
    throw notFound(`Pipeline '${pipeline}' not found in record`);
  }
  const prediction = predictions[pipeline];
  const evaluation: Json = prediction.evaluation ?? {};
  const sql = record.sql ?? [];
  const groundTruth = Object.hasOwn(record, "gt_df") ? record.gt_df : [];
  const [rows, truncated] = frames.predictions[pipeline] ?? [null, false];
  return {
    record_id: recordId,
    pipeline,
    question: record.question || record.utterance || record.page_content || "",
    db_id: record.db_id ?? null,
    ground_truth_sql: typeof sql === "string" ? [sql] : sql,
    predicted_sql: prediction.predicted_sql ?? null,
    evaluation_metrics: evaluation,
    ground_truth_results: Array.isArray(groundTruth) ? groundTruth : [groundTruth],
    ground_truth_result_row_counts: frames.gt.map(([total]) => total),
    ground_truth_results_truncated: frames.gt.some(([, cut]) => cut),
    predicted_result: prediction.predicted_df ?? null,
    predicted_result_row_count: rows,
    predicted_result_truncated: truncated,
    preview_row_limit: PREVIEW_ROWS,
    prompt: prediction.prompt ?? null,
    token_usage: prediction.token_usage ?? null,
    inference_time_ms: prediction.inference_time_ms ?? null,
    execution_time_ms: prediction.execution_time_ms ?? null,
    llm_judge_score: evaluation.llm_score ?? null,
    llm_judge_explanation: evaluation.llm_explanation ?? null,
    sql_execution_error: prediction.sql_execution_error ?? null,
    inference_error: prediction.inference_error ?? null,
  };
}

// ---------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------

/** The benchmark's files, each answering one route. */
const BENCHMARK_FILES: Record<string, string> = {
  summary: "summary.json",
  "summary/by-category": "by-category.json",
  "pipeline-aliases": "aliases.json",
};

/** What a restricted benchmark still publishes. Matches `SUMMARY_ROUTES`. */
const UNRESTRICTED = new Set(["summary", "pipeline-aliases"]);

async function benchmarkRoute(
  id: string,
  rest: string[],
  params: URLSearchParams
): Promise<unknown> {
  const route = rest.join("/");
  const listing = await requireShared("benchmarks.json", "No benchmarks");
  const benchmark = listing.items.find((b: Json) => b.benchmark_id === id);
  const missing = `No results are available for '${id}' on this site.`;
  if (!benchmark) throw notFound(missing);
  if (benchmark.requires_sign_in && !UNRESTRICTED.has(route)) {
    throw new ApiError(401, `Only overall scores are published for '${id}'.`, {
      sign_in_required: true,
    });
  }
  if (Object.hasOwn(BENCHMARK_FILES, route)) {
    return requireShared(`benchmarks/${id}/${BENCHMARK_FILES[route]}`, missing);
  }
  if (route === "errors") return listRecords(await loadRecords(id), params);
  if (route === "insights/binary-metric-confusion-by-pipeline") {
    return confusionByPipeline(id, await loadRecords(id), params);
  }
  if (route === "insights/cross-pipeline-binary-metric-confusion") {
    return confusionAcrossPipelines(id, await loadRecords(id), params);
  }
  if (rest[0] === "errors" && rest.length === 2) {
    return (await loadRecord(id, rest[1])).record;
  }
  if (rest[0] === "errors" && rest.length === 3 && rest[2] === "detail") {
    const pipeline = requiredParam(params, "pipeline");
    return recordDetail(await loadRecord(id, rest[1]), rest[1], pipeline);
  }
  throw notFound("Not Found");
}

/** A listing, or the entry of it that a name picks out. */
async function namedRoute(folder: string, name: string | undefined, missing: string) {
  const index = await requireShared(`${folder}/index.json`, missing);
  if (name === undefined) return index;
  // Looked up rather than fetched blind, so a name is never used as a path
  // unless the export wrote it.
  if (!index.items.some((item: Json) => item.name === name)) throw notFound(missing);
  return requireShared(`${folder}/${encodeURIComponent(name)}.json`, missing);
}

async function route(url: URL): Promise<unknown> {
  const [api, ...path] = url.pathname.split("/").slice(1).map(decodeURIComponent);
  if (api === "api") {
    const [head, ...rest] = path;
    if (head === "me" && !rest.length) return READ_ONLY_SESSION;
    if (head === "deployment" && !rest.length) {
      return requireShared("deployment.json", "Not Found");
    }
    if (head === "evaluation-metric-definitions" && !rest.length) {
      return requireShared("metric-definitions.json", "Not Found");
    }
    if (head === "benchmarks") {
      return rest.length
        ? benchmarkRoute(rest[0], rest.slice(1), url.searchParams)
        : requireShared("benchmarks.json", "Not Found");
    }
    if (head === "docs" && rest.length < 2) {
      return namedRoute("docs", rest[0], "Document not found");
    }
    if (head === "llm-judge" && rest[0] === "configs" && rest.length < 3) {
      return namedRoute("judge-configs", rest[1], "Config not found");
    }
  }
  throw notFound("Not Found");
}

function respond(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

/** Answer an API request the way the server would. */
export async function staticResponse(
  input: string,
  init?: RequestInit
): Promise<Response> {
  let response: Response;
  try {
    if ((init?.method ?? "GET").toUpperCase() !== "GET") {
      throw new ApiError(403, "This is a read-only copy of the dashboard.");
    }
    response = respond(200, await route(new URL(input, "http://static.invalid")));
  } catch (e) {
    // Anything else is a real failure, such as no network, and reaches the
    // view the way a failed fetch does.
    if (!(e instanceof ApiError)) throw e;
    response = respond(e.status, { detail: e.message, ...e.extra });
  }
  init?.signal?.throwIfAborted();
  return response;
}
