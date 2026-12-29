import React, { useEffect, useState } from "react";
import { CodeSnippet } from "@carbon/react";

import { apiFetch, apiUrl } from "../lib/api";
import { routes } from "../lib/routes";

/**
 * What an Eval Playground address opens on the static site.
 *
 * The playground runs SQL and calls models, so it needs a server. Links to it
 * exist, though, and most name a record -- which this site does have. Those go
 * to that record's own page; a bare one says how to run the playground.
 */
interface Props {
  benchmarkId: string | null;
  recordId: string | null;
  pipeline: string | null;
  onRedirect: (href: string) => void;
}

const COMMANDS = `pip install "text2sql-eval-toolkit[dashboard]"
text2sql-eval-toolkit results fetch
text2sql-eval-dashboard --open-browser`;

/** The pipeline the benchmark's own summary would put first. */
async function leadingPipeline(benchmarkId: string): Promise<string | null> {
  const res = await apiFetch(
    apiUrl(`/api/benchmarks/${encodeURIComponent(benchmarkId)}/summary`)
  );
  const { default_sort_metric: metric, pipelines } = await res.json();
  const score = (p: any) => Number(p.metrics?.[metric]?.average ?? -1);
  return [...pipelines].sort((a, b) => score(b) - score(a))[0]?.name ?? null;
}

export const RunsLocally: React.FC<Props> = ({
  benchmarkId,
  recordId,
  pipeline,
  onRedirect,
}) => {
  const [leaving, setLeaving] = useState(Boolean(benchmarkId && recordId));

  useEffect(() => {
    if (!benchmarkId || !recordId) return;
    let cancelled = false;
    void (pipeline ? Promise.resolve(pipeline) : leadingPipeline(benchmarkId))
      .catch(() => null)
      .then((name) => {
        if (cancelled) return;
        if (name) onRedirect(routes.pipelineRecord(benchmarkId, name, recordId));
        else setLeaving(false);
      });
    return () => {
      cancelled = true;
    };
  }, [benchmarkId, recordId, pipeline, onRedirect]);

  if (leaving) return null;

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: "0.75rem" }}>
      <h3 style={{ margin: 0 }}>Eval Playground</h3>
      <p style={{ margin: 0, maxWidth: "46rem", lineHeight: 1.45 }}>
        The playground runs SQL and calls the LLM judge, so it is not part of
        this site. To use it, run the dashboard on your own machine:
      </p>
      <CodeSnippet type="multi" feedback="Copied">
        {COMMANDS}
      </CodeSnippet>
    </div>
  );
};
