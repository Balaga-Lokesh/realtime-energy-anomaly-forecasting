import { useEffect, useState } from "react";
import { useApi, useLiveVersion, useNow } from "./api.js";
import { fmtAgo, fmtInt } from "./format.js";
import LiveView from "./views/LiveView.jsx";
import ForecastView from "./views/ForecastView.jsx";
import AnomalyView from "./views/AnomalyView.jsx";
import ShapesView from "./views/ShapesView.jsx";
import PerformanceView from "./views/PerformanceView.jsx";

const VIEWS = [
  { id: "live", label: "Live", Component: LiveView },
  { id: "forecast", label: "Forecasting", Component: ForecastView },
  { id: "anomaly", label: "Alert rules", Component: AnomalyView },
  { id: "shapes", label: "Daily shapes", Component: ShapesView },
  { id: "performance", label: "Performance", Component: PerformanceView },
];

function initialView() {
  const hash = window.location.hash.slice(1);
  return VIEWS.some((v) => v.id === hash) ? hash : "live";
}

function Status({ overview, connected }) {
  const now = useNow();
  if (!connected) {
    return <p className="status status--down"><span className="status__dot" aria-hidden="true" />Can't reach the dashboard API</p>;
  }
  if (!overview || overview.status === "starting") {
    return <p className="status"><span className="status__dot" aria-hidden="true" />Reading saved output</p>;
  }
  if (overview.status === "waiting") {
    return <p className="status"><span className="status__dot" aria-hidden="true" />Waiting for the first readings</p>;
  }
  const age = (now - overview.last_event_ms) / 1000;
  const live = age < 30;
  return (
    <div className="status-group">
      <p className={live ? "status status--live" : "status"}>
        <span className="status__dot" aria-hidden="true" />
        {live ? "Live" : "Paused"}, last reading {fmtAgo(age)}
      </p>
      <p className="pipeline">
        Kafka <span className="pipeline__rate">{live ? `${fmtInt(overview.events_per_sec)} readings/s` : "idle"}</span>
        <span className="pipeline__arrow" aria-hidden="true">→</span>Spark Streaming
        <span className="pipeline__arrow" aria-hidden="true">→</span>MLlib
      </p>
    </div>
  );
}

export default function App() {
  const [view, setView] = useState(initialView);
  const live = useLiveVersion();
  const { data: overview } = useApi("/api/overview?hours=24", live.version);

  useEffect(() => {
    if (window.location.hash.slice(1) !== view) window.history.pushState(null, "", `#${view}`);
  }, [view]);

  useEffect(() => {
    const onHash = () => setView(initialView());
    window.addEventListener("popstate", onHash);
    return () => window.removeEventListener("popstate", onHash);
  }, []);

  const { Component } = VIEWS.find((v) => v.id === view);
  return (
    <div className="app">
      <header className="topbar">
        <div className="brand">
          <h1 className="brand__name">Meter Stream</h1>
          <p className="brand__sub">London homes, read every half-hour, replayed live</p>
        </div>
        <nav className="tabs" aria-label="Dashboard views">
          {VIEWS.map((v) => (
            <button key={v.id} type="button" className="tabs__tab" aria-current={view === v.id ? "page" : undefined}
              onClick={() => setView(v.id)}>
              {v.label}
            </button>
          ))}
        </nav>
        <Status overview={overview} connected={live.connected} />
      </header>
      <main className="main">
        <Component version={live.version} />
      </main>
    </div>
  );
}
