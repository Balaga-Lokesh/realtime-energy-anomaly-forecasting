import {
  Bar, BarChart, CartesianGrid, LabelList, ReferenceLine, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis,
  ZAxis,
} from "recharts";
import { useApi } from "../api.js";
import { C, axis } from "../theme.js";
import { Key, LoadState, Missing } from "../components/common.jsx";

const DETECT = [
  ["spike_0.5", "Spike, +0.5 kWh"],
  ["spike_1", "Spike, +1 kWh"],
  ["spike_2", "Spike, +2 kWh"],
  ["sustained_0.3", "2 hours, +0.3 kWh"],
  ["sustained_0.6", "2 hours, +0.6 kWh"],
  ["sustained_1", "2 hours, +1 kWh"],
];
const FAMILIES = {
  rolling_z: { label: "Plain z-score", color: C.mist },
  seasonal_z: { label: "Time-of-day z-score", color: C.pen },
  seasonal_z_log: { label: "Time-of-day, log scale", color: C.teal },
  seasonal_z_2_in_a_row: { label: "Time-of-day, two in a row", color: C.pencil },
  seasonal_z_log_2_in_a_row: { label: "Log scale, two in a row", color: C.ink },
};
const BUDGET = 0.2;

function Diamond({ cx, cy }) {
  const r = 9;
  return <path d={`M${cx} ${cy - r}L${cx + r} ${cy}L${cx} ${cy + r}L${cx - r} ${cy}Z`} fill={C.carmine} stroke="#fff" strokeWidth={1.5} />;
}

function describe(rule, chosen) {
  if (rule.rule === chosen) return "Chosen: two in a row above 4, or one reading above 6 (log scale)";
  return `${FAMILIES[rule.rule]?.label ?? rule.rule}, above ${rule.threshold}`;
}

function PointTip({ active, payload, chosen }) {
  if (!active || !payload?.length) return null;
  const r = payload[0].payload;
  return (
    <div className="tooltip">
      <p className="tooltip__label">{describe(r, chosen)}</p>
      <p className="tooltip__row">False alarms: <strong>{r.x.toFixed(2)} per home per day</strong></p>
      <p className="tooltip__row">Added anomalies caught: <strong>{r.y.toFixed(0)}%</strong></p>
    </div>
  );
}

export default function AnomalyView() {
  const { data, error } = useApi("/api/results/anomaly");
  if (!data) return <LoadState error={error} />;
  if (!data.rules) return <Missing what="alert-rule evaluation" command="python src/analysis/anomaly_eval.py" />;

  const rules = data.rules.map((r) => ({
    ...r,
    x: r.false_alerts_per_household_day,
    y: (DETECT.reduce((s, [k]) => s + r[k], 0) / DETECT.length) * 100,
  }));
  const chosen = rules.find((r) => r.rule === data.chosen);
  const find = (name, thr) => rules.find((r) => r.rule === name && r.threshold === thr);
  const compare = [
    { rule: chosen, label: "Chosen rule", color: C.carmine },
    { rule: find("seasonal_z_log", 5), label: "Log scale, one reading above 5", color: C.teal },
    { rule: find("rolling_z", 5), label: "Plain z-score above 5", color: C.mist },
  ].filter((c) => c.rule);
  const bars = DETECT.map(([key, label]) => Object.fromEntries([["name", label],
    ...compare.map((c) => [c.label, Math.round(c.rule[key] * 100)])]));

  return (
    <div className="report">
      <header className="report__head">
        <h2 className="report__title">Which alert rule can you trust?</h2>
        <p className="report__lede">
          The data has no labelled faults, so 600 anomalies of known size and timing were added to real readings from
          October to December 2013, then every rule was run over them. Each dot is one rule: further right means more
          false alarms, higher means more of the added anomalies were caught.
        </p>
      </header>

      <div className="panel">
        <Key items={[...Object.values(FAMILIES).map((f) => ({ label: f.label, color: f.color, dot: true })),
          { label: "Chosen rule", color: C.carmine, dot: true }]} />
        <ResponsiveContainer width="100%" height={360}>
          <ScatterChart margin={{ top: 16, right: 24, bottom: 24, left: 8 }}>
            <CartesianGrid stroke={C.grid} />
            <XAxis type="number" dataKey="x" {...axis} domain={[0, 1.4]} ticks={[0, 0.2, 0.4, 0.6, 0.8, 1, 1.2, 1.4]}
              tickFormatter={(v) => v.toFixed(1)}
              label={{ value: "False alarms per home per day", position: "insideBottom", offset: -14, fill: C.pencil, fontSize: 12 }} />
            <YAxis type="number" dataKey="y" {...axis} width={48} domain={[0, 70]} ticks={[0, 10, 20, 30, 40, 50, 60, 70]}
              tickFormatter={(v) => `${v}%`}
              label={{ value: "Anomalies caught", angle: -90, position: "insideLeft", fill: C.pencil, fontSize: 12 }} />
            <ZAxis range={[70, 70]} />
            <Tooltip content={<PointTip chosen={data.chosen} />} cursor={false} />
            <ReferenceLine x={BUDGET} stroke={C.ink} strokeDasharray="4 4"
              label={{ value: "Budget: one alert per home every 5 days", position: "insideTopLeft", fill: C.ink, fontSize: 12 }} />
            {Object.entries(FAMILIES).map(([key, f]) => (
              <Scatter key={key} data={rules.filter((r) => r.rule === key)} fill={f.color} isAnimationActive={false} />
            ))}
            {chosen && (
              <Scatter data={[chosen]} fill={C.carmine} shape={Diamond} isAnimationActive={false}>
                <LabelList dataKey="y" position="right" offset={14} formatter={() => "chosen rule"} fill={C.carmine} fontSize={13} />
              </Scatter>
            )}
          </ScatterChart>
        </ResponsiveContainer>
      </div>
      <p className="finding">
        Inside the budget, the chosen rule catches about as many anomalies on average as the best single-reading rule,
        with fewer false alarms ({chosen ? chosen.x.toFixed(2) : "–"} per home per day). No rule catches small changes: a
        +0.5 kWh spike looks like someone boiling a kettle.
      </p>

      <div className="panel">
        <h3 className="panel-title">What each rule catches, by kind of anomaly</h3>
        <Key items={compare.map((c) => ({ label: c.label, color: c.color, dot: true }))} />
        <ResponsiveContainer width="100%" height={280}>
          <BarChart data={bars} margin={{ top: 12, right: 16, bottom: 4, left: 4 }}>
            <CartesianGrid stroke={C.grid} vertical={false} />
            <XAxis dataKey="name" {...axis} interval={0} />
            <YAxis {...axis} width={44} domain={[0, 100]} tickFormatter={(v) => `${v}%`} />
            <Tooltip content={({ active, payload, label }) => active && payload?.length ? (
              <div className="tooltip">
                <p className="tooltip__label">{label}</p>
                {payload.map((p) => <p key={p.dataKey} className="tooltip__row">{p.dataKey}: <strong>{p.value}%</strong></p>)}
              </div>
            ) : null} cursor={{ fill: C.grid, opacity: 0.4 }} />
            {compare.map((c) => <Bar key={c.label} dataKey={c.label} fill={c.color} isAnimationActive={false} />)}
          </BarChart>
        </ResponsiveContainer>
        <p className="panel-note">
          The chosen rule trades some mid-size spikes for sustained increases, like heating left on, which waste the
          most energy. One-off half-hour spikes are usually ordinary appliance use.
        </p>
      </div>
    </div>
  );
}
