import React from "react";
import { RESULTS_DATASET_URL, STATIC_SITE } from "../lib/site";

/**
 * Says what the static site leaves out of a record.
 *
 * "Raw JSON" promises the whole record, and there it is not: agent traces are
 * most of the results by size, and a result table can run to 86,000 rows. The
 * dataset has both.
 */
export const PublishedRecordNote: React.FC = () =>
  STATIC_SITE ? (
    <p style={{ margin: "0.3rem 0", fontSize: "0.8125rem" }}>
      Agent traces are left out here, and result tables stop at 200 rows. The{" "}
      <a href={RESULTS_DATASET_URL} target="_blank" rel="noopener noreferrer">
        published dataset
      </a>{" "}
      has every record in full.
    </p>
  ) : null;
