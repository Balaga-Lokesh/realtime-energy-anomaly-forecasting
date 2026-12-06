import { Bar, BarChart, CartesianGrid, Cell, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { useApi } from "../api.js";
import { C, axis } from "../theme.js";
import { ChartTooltip, Key, LoadState, Missing } from "../components/common.jsx";

const COLORS = [C.ink, C.teal, C.pen, C.amber, C.carmine, C.mist, C.pencil, C.grid];
const EVENING = "evening 18-24";

function name(profile, profiles) {
  const evenings = profiles.map((p) => p[EVENING]);
  if (profile[EVENING] === Math.max(...evenings)) return "Evening-heavy days";
  if (profile[EVENING] === Math.min(...evenings)) return "Spread-out days";
  return `Group ${profile.cluster + 1}`;
}

export default function ShapesView() {
  const { data, error } = useApi("/api/results/clusters");
  if (!data) return <LoadState error={error} />;
  if (!data.centres || !data.profiles) return <Missing what="daily-shape clusters" command="python src/ml/cluster.py" />;

  const profiles = data.profiles.map((p) => ({ ...p, name: name(p, data.profiles) }));
  const hours = Array.from({ length: 24 }, (_, h) => ({ hour: h }));
  for (const c of data.centres) hours[c.hour][`c${c.cluster}`] = +(c.share * 100).toFixed(2);
  const totalDays = profiles.reduce((s, p) => s + p.days, 0);
  const k = data.k_selection?.map((r) => ({ k: r.k, silhouette: r.silhouette }));
  const bestK = k && k.reduce((a, b) => (b.silhouette > a.silhouette ? b : a)).k;

  return (
    <div className="report">
      <header className="report__head">
        <h2 className="report__title">Two kinds of day</h2>
        <p className="report__lede">
          K-means grouped {totalDays.toLocaleString("en-GB")} home-days from January to September 2013 by when in the
          day the energy was used, ignoring how much. A day far from both shapes is flagged as unusual.
        </p>
      </header>

      <div className="panel">
        <Key items={profiles.map((p) => ({ label: p.name, color: COLORS[p.cluster], width: 3 }))} />
        <ResponsiveContainer width="100%" height={320}>
          <LineChart data={hours} margin={{ top: 12, right: 16, bottom: 4, left: 4 }}>
            <CartesianGrid stroke={C.grid} />
            <XAxis dataKey="hour" {...axis} ticks={[0, 3, 6, 9, 12, 15, 18, 21]} tickFormatter={(h) => `${String(h).padStart(2, "0")}:00`} />
            <YAxis {...axis} width={44} tickFormatter={(v) => `${v}%`} />
            <Tooltip content={<ChartTooltip labelFormat={(h) => `${String(h).padStart(2, "0")}:00 to ${String(h + 1).padStart(2, "0")}:00`}
              valueFormat={(v) => `${v.toFixed(1)}% of the day's energy`} />} />
            {profiles.map((p) => (
              <Line key={p.cluster} dataKey={`c${p.cluster}`} name={p.name} stroke={COLORS[p.cluster]} strokeWidth={3}
                dot={false} isAnimationActive={false} />
            ))}
          </LineChart>
        </ResponsiveContainer>
      </div>

      <div className="duo">
        <div className="panel">
          <h3 className="panel-title">The groups side by side</h3>
          <table className="table">
            <thead>
              <tr>
                <th scope="col">Group</th><th scope="col">Days</th><th scope="col">Weekend days</th>
                <th scope="col">Energy per day</th><th scope="col">Busiest hour</th><th scope="col">Used after 18:00</th>
              </tr>
            </thead>
            <tbody>
              {profiles.map((p) => (
                <tr key={p.cluster}>
                  <th scope="row">
                    <span className="swatch" style={{ background: COLORS[p.cluster] }} aria-hidden="true" />{p.name}
                  </th>
                  <td>{p.days.toLocaleString("en-GB")}</td>
                  <td>{p.weekend_pct}%</td>
                  <td>{p.avg_daily_kwh} kWh</td>
                  <td>{String(p.peak_hour).padStart(2, "0")}:00</td>
                  <td>{p[EVENING]}%</td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="panel-note">
            Two in seven days are weekend days, so a group well above 28.6% leans towards days spent at home.
          </p>
        </div>
        {k && (
          <div className="panel">
            <h3 className="panel-title">Why {bestK} groups</h3>
            <p className="panel-note">Silhouette score: how cleanly days separate into groups. Higher is better.</p>
            <ResponsiveContainer width="100%" height={200}>
              <BarChart data={k} margin={{ top: 8, right: 16, bottom: 4, left: 4 }}>
                <CartesianGrid stroke={C.grid} vertical={false} />
                <XAxis dataKey="k" {...axis} tickFormatter={(v) => `${v} groups`} />
                <YAxis {...axis} width={44} />
                <Tooltip content={<ChartTooltip labelFormat={(v) => `${v} groups`} valueFormat={(v) => v.toFixed(3)} />}
                  cursor={{ fill: C.grid, opacity: 0.4 }} />
                <Bar dataKey="silhouette" name="Silhouette" isAnimationActive={false}>
                  {k.map((r) => <Cell key={r.k} fill={r.k === bestK ? C.ink : C.mist} />)}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        )}
      </div>
      <p className="finding">
        One limit: the groups ignore the day of the week, so a home with a regular but unusual Sunday routine is flagged
        every Sunday. Four of the ten most unusual days in the test period came from one home, all on Sundays.
      </p>
    </div>
  );
}
