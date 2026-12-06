import { useState } from "react";
import {
  Bar, BarChart, CartesianGrid, ComposedChart, Line, ReferenceLine, ResponsiveContainer, Scatter, Tooltip, XAxis, YAxis,
} from "recharts";
import { useApi } from "../api.js";
import { dayTicks, fmtClock, fmtDay, fmtDayShort, fmtDayTime, fmtInt, fmtPct } from "../format.js";
import { C, axis } from "../theme.js";
import Register from "../components/Register.jsx";
import { ChartTooltip, Key, LoadState } from "../components/common.jsx";

const WINDOWS = [
  { hours: 24, label: "24 h" },
  { hours: 48, label: "48 h" },
  { hours: 168, label: "7 days" },
];

function timeAxis(points) {
  const min = points[0].t;
  const max = points[points.length - 1].t;
  const span = (max - min) / 3.6e6;
  const ticks = dayTicks(min, max, span > 96 ? 24 : span > 30 ? 12 : 6);
  const format = (t) => (new Date(t).getUTCHours() === 0 ? fmtDayShort(t) : fmtClock(t));
  return { domain: [min, max], ticks, format };
}

function WindowPicker({ hours, onChange }) {
  return (
    <fieldset className="segmented">
      <legend className="segmented__legend">Show the last</legend>
      {WINDOWS.map((w) => (
        <label key={w.hours} className="segmented__option">
          <input type="radio" name="window" value={w.hours} checked={hours === w.hours} onChange={() => onChange(w.hours)} />
          <span>{w.label}</span>
        </label>
      ))}
    </fieldset>
  );
}

// Sits just left of the "now" line so it never runs off the right edge of the chart.
function LatestLabel({ viewBox }) {
  if (!viewBox) return null;
  return (
    <text x={viewBox.x - 6} y={viewBox.y + 14} textAnchor="end" fill={C.pencil} fontSize={12}>
      latest reading
    </text>
  );
}

function DemandTrace({ points, latest }) {
  if (points.length < 2) return <p className="empty">The trace appears after the first few complete half-hours.</p>;
  const x = timeAxis(points);
  const kwh = (v) => `${v.toFixed(1)} kWh`;
  return (
    <>
      <div className="chart-head">
        <h2 className="chart-title">Total demand of all homes, per half-hour</h2>
        <Key items={[
          { label: "Actual", color: C.ink, width: 2.5 },
          { label: "Forecast made 30 min earlier", color: C.pen, dash: "5 4" },
        ]} />
      </div>
      <ResponsiveContainer width="100%" height={300}>
        <ComposedChart data={points} syncId="demand" margin={{ top: 12, right: 12, bottom: 0, left: 4 }}>
          <CartesianGrid stroke={C.grid} />
          <XAxis dataKey="t" type="number" scale="time" domain={x.domain} ticks={x.ticks} tickFormatter={x.format} hide />
          <YAxis {...axis} width={52} tickFormatter={(v) => v.toFixed(0)}
            label={{ value: "kWh", angle: -90, position: "insideLeft", fill: C.pencil, fontSize: 12 }} />
          <Tooltip content={<ChartTooltip labelFormat={fmtDayTime} valueFormat={kwh} />} />
          <ReferenceLine x={latest} stroke={C.ink} strokeDasharray="2 3" label={<LatestLabel />} />
          <Line dataKey="actual" name="Actual" stroke={C.ink} strokeWidth={2.5} dot={false} isAnimationActive={false} />
          <Line dataKey="forecast" name="Forecast" stroke={C.pen} strokeWidth={2} strokeDasharray="5 4" dot={false}
            isAnimationActive={false} />
        </ComposedChart>
      </ResponsiveContainer>
      <p className="chart-subhead">Alerts raised in each half-hour</p>
      <ResponsiveContainer width="100%" height={70}>
        <BarChart data={points} syncId="demand" margin={{ top: 0, right: 12, bottom: 0, left: 4 }}>
          <XAxis dataKey="t" type="number" scale="time" domain={x.domain} ticks={x.ticks} tickFormatter={x.format} {...axis} />
          <YAxis width={52} tick={false} axisLine={false} allowDecimals={false} />
          <Tooltip content={<ChartTooltip labelFormat={fmtDayTime} />} cursor={{ fill: C.grid }} />
          <Bar dataKey="sustained" name="Sustained" stackId="a" fill={C.carmine} barSize={4} isAnimationActive={false} />
          <Bar dataKey="spike" name="Spike" stackId="a" fill={C.amber} barSize={4} isAnimationActive={false} />
        </BarChart>
      </ResponsiveContainer>
    </>
  );
}

function AlertFeed({ alerts, selected, onPick, windowLabel }) {
  return (
    <section className="sheet feed" aria-labelledby="feed-title">
      <h2 className="section-title" id="feed-title">Alerts, last {windowLabel}</h2>
      <p className="section-note">
        <span className="badge badge--spike">Spike</span> one half-hour far above what this home usually uses then.{" "}
        <span className="badge badge--sustained">Sustained</span> two half-hours in a row clearly above it.
      </p>
      {alerts.length === 0 ? (
        <p className="empty">No alerts in this window. Homes need 3 days of history before they are checked.</p>
      ) : (
        <ul className="feed__list">
          {alerts.map((a) => (
            <li key={`${a.household_id}-${a.t}`}>
              <button type="button" className="alert-row" aria-pressed={selected === a.household_id}
                onClick={() => onPick(a.household_id)}>
                <span className={`badge badge--${a.type}`}>{a.type === "spike" ? "Spike" : "Sustained"}</span>
                <span className="alert-row__who">{a.household_id}</span>
                <span className="alert-row__when">{fmtDayTime(a.t)}</span>
                <span className="alert-row__what">
                  {a.kwh.toFixed(2)} kWh <span className="alert-row__usual">usually {a.usual.toFixed(2)}</span>
                </span>
              </button>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

function HouseholdTrace({ household, error, id }) {
  if (!id) {
    return (
      <section className="sheet household">
        <h2 className="section-title">One home up close</h2>
        <p className="empty">Choose an alert to see that home's readings.</p>
      </section>
    );
  }
  if (error) {
    return (
      <section className="sheet household">
        <h2 className="section-title">{id}</h2>
        <p className="empty">{error}</p>
      </section>
    );
  }
  if (!household) return <section className="sheet household"><LoadState /></section>;

  const points = household.points;
  const x = timeAxis(points);
  const spikes = points.filter((p) => p.alert === "spike");
  const sustained = points.filter((p) => p.alert === "sustained");
  const total = household.spikes + household.sustained;
  return (
    <section className="sheet household" aria-labelledby="household-title">
      <h2 className="section-title" id="household-title">{household.household_id}</h2>
      <p className="section-note">
        {household.acorn && household.acorn !== "ACORN-" ? `${household.acorn} area. ` : ""}
        {total === 0 ? "No alerts" : `${total} alert${total === 1 ? "" : "s"}`} in this window
        {total > 0 && ` (${household.spikes} spike, ${household.sustained} sustained)`}.
      </p>
      <Key items={[
        { label: "Reading", color: C.ink, width: 2 },
        { label: "Usual at this time of day", color: C.mist, dash: "3 3" },
        { label: "Forecast", color: C.pen, dash: "5 4" },
        { label: "Spike", color: C.amber, dot: true },
        { label: "Sustained", color: C.carmine, dot: true },
      ]} />
      <ResponsiveContainer width="100%" height={260}>
        <ComposedChart data={points} margin={{ top: 12, right: 12, bottom: 0, left: 4 }}>
          <CartesianGrid stroke={C.grid} />
          <XAxis dataKey="t" type="number" scale="time" domain={x.domain} ticks={x.ticks} tickFormatter={x.format} {...axis} />
          <YAxis {...axis} width={44} tickFormatter={(v) => v.toFixed(1)} />
          <Tooltip content={<ChartTooltip labelFormat={fmtDayTime} valueFormat={(v) => `${v.toFixed(3)} kWh`} />} />
          <Line dataKey="usual" name="Usual" stroke={C.mist} strokeDasharray="3 3" dot={false} isAnimationActive={false} />
          <Line dataKey="kwh" name="Reading" stroke={C.ink} strokeWidth={2} dot={false} isAnimationActive={false} />
          <Line dataKey="forecast" name="Forecast" stroke={C.pen} strokeDasharray="5 4" dot={false} isAnimationActive={false} />
          <Scatter data={spikes} dataKey="kwh" name="Spike" fill={C.amber} isAnimationActive={false} />
          <Scatter data={sustained} dataKey="kwh" name="Sustained" fill={C.carmine} isAnimationActive={false} />
        </ComposedChart>
      </ResponsiveContainer>
    </section>
  );
}

function Waiting() {
  return (
    <div className="notice notice--wide">
      <p className="notice__title">No readings have reached the dashboard yet.</p>
      <p>Start the Spark stream, then the producer. This page updates by itself as soon as Spark writes its first batch.</p>
    </div>
  );
}

export default function LiveView({ version }) {
  const [hours, setHours] = useState(48);
  const [picked, setPicked] = useState(null);
  const q = `hours=${hours}`;
  const { data: ov, error } = useApi(`/api/overview?${q}`, version);
  const { data: demand } = useApi(`/api/demand?${q}`, version);
  const { data: alerts } = useApi(`/api/alerts?${q}&limit=60`, version);
  const householdId = picked ?? alerts?.[0]?.household_id ?? null;
  const household = useApi(householdId ? `/api/households/${encodeURIComponent(householdId)}?${q}` : null, version);

  if (!ov || ov.status === "starting") return <LoadState error={error} />;
  if (ov.status === "waiting") return <Waiting />;

  const windowLabel = WINDOWS.find((w) => w.hours === hours).label;
  const fc = ov.forecast;
  return (
    <div className="live">
      <section className="hero" aria-label="Replay clock and next forecast">
        <div className="hero__clock">
          <p className="clock"><time>{fmtClock(ov.latest_ts)}</time></p>
          <p className="clock__date">{fmtDay(ov.latest_ts)}, half-hour {ov.half_hour_of_day} of 48</p>
        </div>
        <div className="hero__next">
          {ov.next_forecast ? (
            <>
              <p className="hero__next-label">Forecast for {fmtClock(ov.next_forecast.t)}</p>
              <p className="hero__next-value">{ov.next_forecast.kwh.toFixed(1)}<span> kWh</span></p>
              <p className="hero__next-note">across {ov.next_forecast.households} homes</p>
            </>
          ) : (
            <p className="hero__next-note">Forecasts start once homes have 7 days of history.</p>
          )}
        </div>
        <WindowPicker hours={hours} onChange={setHours} />
      </section>

      <section className="sheet sheet--graph trace" aria-label="Total demand trace">
        <DemandTrace points={demand ?? []} latest={ov.latest_ts} />
      </section>

      <section className="strip" aria-label="Key figures">
        <div className="strip__cell strip__cell--register">
          <p className="strip__label">Readings processed by Spark</p>
          <Register value={ov.readings} label="Readings processed by Spark" />
        </div>
        <div className="strip__cell">
          <p className="strip__label">Homes reporting</p>
          <p className="strip__value">{fmtInt(ov.households)}</p>
        </div>
        <div className="strip__cell">
          <p className="strip__label">Alerts, last {windowLabel}</p>
          <p className="strip__value">
            {fmtInt(ov.alerts.spike + ov.alerts.sustained)}
            <span className="strip__split">
              <span className="dot dot--spike" aria-hidden="true" />{ov.alerts.spike} spike
              <span className="dot dot--sustained" aria-hidden="true" />{ov.alerts.sustained} sustained
            </span>
          </p>
        </div>
        <div className="strip__cell">
          <p className="strip__label">Forecast error on total demand</p>
          <p className="strip__value">{fmtPct(fc.gbt_wape)}</p>
          <p className="strip__note">
            {fc.persistence_wape != null
              ? `Repeating the last reading: ${fmtPct(fc.persistence_wape)}`
              : "Shown once forecasts can be checked"}
          </p>
        </div>
      </section>

      <div className="split">
        <AlertFeed alerts={alerts ?? []} selected={householdId} onPick={setPicked} windowLabel={windowLabel} />
        <HouseholdTrace id={householdId} household={household.data} error={household.error} />
      </div>
    </div>
  );
}
