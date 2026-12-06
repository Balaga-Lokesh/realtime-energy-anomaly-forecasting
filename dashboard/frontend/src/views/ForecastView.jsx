import { Bar, BarChart, CartesianGrid, Cell, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { useApi } from "../api.js";
import { C, MODEL_STYLE, axis } from "../theme.js";
import { ChartTooltip, Key, LoadState, Missing } from "../components/common.jsx";

const MODELS = ["gbt", "random_forest", "linear_regression", "persistence", "seasonal_naive_day", "seasonal_naive_week"];
const FEATURE_NAMES = {
  energy_kwh: "Current reading",
  lag_1: "Reading 30 min earlier",
  lag_2: "Reading 1 h earlier",
  lag_48: "Same time yesterday",
  lag_336: "Same time last week",
  mean_2h: "Average, last 2 h",
  mean_24h: "Average, last 24 h",
  roll_mean: "Average, last 7 days",
  roll_std: "Spread, last 7 days",
  target_slot: "Half-hour of day",
  target_dow: "Day of week",
  target_is_weekend: "Weekend",
  target_is_holiday: "Bank holiday",
  acorn_idx: "Acorn group",
  tariff_idx: "Tariff",
};

function byHorizon(metrics, key) {
  const rows = {};
  for (const m of metrics) {
    rows[m.horizon] ??= { minutes: m.horizon * 30 };
    rows[m.horizon][m.model] = +(m[key] * 100).toFixed(2);
  }
  return Object.values(rows).sort((a, b) => a.minutes - b.minutes);
}

function ErrorByHorizon({ title, rows, height = 260 }) {
  return (
    <div className="panel">
      <h3 className="panel-title">{title}</h3>
      <ResponsiveContainer width="100%" height={height}>
        <LineChart data={rows} margin={{ top: 8, right: 16, bottom: 4, left: 4 }}>
          <CartesianGrid stroke={C.grid} />
          <XAxis dataKey="minutes" {...axis} tickFormatter={(m) => `${m} min`} />
          <YAxis {...axis} width={44} tickFormatter={(v) => `${v}%`} domain={[0, "auto"]} />
          <Tooltip content={<ChartTooltip labelFormat={(m) => `${m} min ahead`} valueFormat={(v) => `${v.toFixed(1)}%`} />} />
          {MODELS.filter((m) => rows[0]?.[m] != null).map((m) => (
            <Line key={m} dataKey={m} name={MODEL_STYLE[m].label} stroke={MODEL_STYLE[m].color} strokeWidth={MODEL_STYLE[m].width}
              strokeDasharray={MODEL_STYLE[m].dash} dot={{ r: 3 }} isAnimationActive={false} />
          ))}
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}

export default function ForecastView() {
  const { data, error } = useApi("/api/results/forecast");
  if (!data) return <LoadState error={error} />;
  if (!data.metrics) return <Missing what="forecast results" command="python src/ml/forecast.py" />;

  const agg = byHorizon(data.metrics, "aggregate_wape");
  const home = byHorizon(data.metrics, "wape");
  const first = agg[0];
  const last = agg[agg.length - 1];
  const bestBaselineLast = Math.min(last.persistence, last.seasonal_naive_day, last.seasonal_naive_week);

  const live = data.live && Object.fromEntries(data.live.map((r) => [r.model, r]));
  const liveRows = live && [
    { name: "Gradient-boosted trees", value: live.live_gbt.aggregate_wape * 100, color: C.ink },
    { name: "Repeat the last reading", value: live.persistence.aggregate_wape * 100, color: C.mist },
    { name: "Same time yesterday", value: live.seasonal_naive_day.aggregate_wape * 100, color: C.grid },
  ];

  const importance = (data.importance || [])
    .filter((r) => r.model === "gbt" && r.horizon === 1)
    .slice(0, 8)
    .map((r) => ({ name: FEATURE_NAMES[r.feature] || r.feature, value: +(r.importance * 100).toFixed(1) }));

  const weather = data.weather && data.weather.filter((r) => r.model === "gbt").map((w) => {
    const base = data.metrics.find((m) => m.model === "gbt" && m.horizon === w.horizon);
    return { minutes: w.horizon * 30, without: base?.aggregate_wape, with: w.aggregate_wape };
  });

  return (
    <div className="report">
      <header className="report__head">
        <h2 className="report__title">How close are the forecasts?</h2>
        <p className="report__lede">
          Error on October to December 2013, three months no model saw in training. Each model predicts every home's
          reading 30 to 120 minutes ahead. Lower is better.
        </p>
      </header>

      <Key items={MODELS.map((m) => ({ label: MODEL_STYLE[m].label, color: MODEL_STYLE[m].color,
        width: MODEL_STYLE[m].width, dash: MODEL_STYLE[m].dash }))} />
      <div className="duo">
        <ErrorByHorizon title="Total demand of all homes" rows={agg} />
        <ErrorByHorizon title="Each home on its own" rows={home} />
      </div>
      <p className="finding">
        For total demand, gradient-boosted trees miss by {first.gbt.toFixed(1)}% half an hour ahead, against{" "}
        {first.persistence.toFixed(1)}% for simply repeating the last reading, and {last.gbt.toFixed(1)}% vs{" "}
        {bestBaselineLast.toFixed(1)}% for the best simple rule two hours ahead. For a single home the gain nearly
        vanishes: one home's next half-hour is hard to predict, but the errors cancel out across homes.
      </p>

      <div className="duo">
        {liveRows && (
          <div className="panel">
            <h3 className="panel-title">Scored live in the stream, January and February 2014</h3>
            <p className="panel-note">Total-demand error of forecasts made 30 minutes ahead, on data two to six months newer than the training data.</p>
            <ResponsiveContainer width="100%" height={150}>
              <BarChart data={liveRows} layout="vertical" margin={{ top: 4, right: 40, bottom: 4, left: 8 }}>
                <XAxis type="number" hide domain={[0, "auto"]} />
                <YAxis type="category" dataKey="name" width={170} {...axis} axisLine={false} />
                <Bar dataKey="value" barSize={18} isAnimationActive={false}
                  label={{ position: "right", fill: C.ink, fontSize: 13, formatter: (v) => `${v.toFixed(1)}%` }}>
                  {liveRows.map((r) => <Cell key={r.name} fill={r.color} />)}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        )}
        {importance.length > 0 && (
          <div className="panel">
            <h3 className="panel-title">What the 30-minute model relies on</h3>
            <p className="panel-note">Share of the model's splits, gradient-boosted trees.</p>
            <ResponsiveContainer width="100%" height={230}>
              <BarChart data={importance} layout="vertical" margin={{ top: 4, right: 40, bottom: 4, left: 8 }}>
                <XAxis type="number" hide />
                <YAxis type="category" dataKey="name" width={170} {...axis} axisLine={false} />
                <Bar dataKey="value" fill={C.pen} barSize={14} isAnimationActive={false}
                  label={{ position: "right", fill: C.ink, fontSize: 12, formatter: (v) => `${v}%` }} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        )}
      </div>

      {weather?.length > 0 && (
        <div className="panel">
          <h3 className="panel-title">Does adding the weather help?</h3>
          <table className="table">
            <thead>
              <tr><th scope="col">Forecast ahead</th><th scope="col">Without weather</th><th scope="col">With temperature and humidity</th></tr>
            </thead>
            <tbody>
              {weather.map((w) => (
                <tr key={w.minutes}>
                  <td>{w.minutes} min</td>
                  <td>{(w.without * 100).toFixed(2)}%</td>
                  <td>{(w.with * 100).toFixed(2)}%</td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="panel-note">
            Total-demand error, even using the weather that actually happened. The gain is at most about 2%, so the
            live model leaves weather out.
          </p>
        </div>
      )}
    </div>
  );
}
