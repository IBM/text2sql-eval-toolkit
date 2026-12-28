import React from "react";
import ReactDOM from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { App } from "./pages/App";
import { reloadOnMissingChunk } from "./lib/chunkReload";
import { BASE_PATH } from "./lib/site";
import "@carbon/styles/css/styles.css";
import "./app.css";

reloadOnMissingChunk();

// BrowserRouter (not HashRouter) so shared links are clean paths. This requires
// the server to serve index.html for unknown non-/api paths; see mount_static()
// in ui/server.py. On the static site GitHub Pages' 404.html plays that part.
ReactDOM.createRoot(document.getElementById("root") as HTMLElement).render(
  <React.StrictMode>
    <BrowserRouter basename={BASE_PATH || "/"}>
      <App />
    </BrowserRouter>
  </React.StrictMode>,
);
