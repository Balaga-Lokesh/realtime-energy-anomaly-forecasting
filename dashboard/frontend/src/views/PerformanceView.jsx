import { Bar, BarChart, CartesianGrid, Cell, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { useApi } from "../api.js";
import { C, axis } from "../theme.js";
import { ChartTooltip, Key, LoadState, Missing } from "../components/common.jsx";

const PIPELINES = {
  ingest: { label: "Validate and window", color: C.pen },
  features: { label: "Per-home features and alerts", color: C.ink },
};
const SERIAL_SHARE = 0.3; // Amdahl fit to the measured per-home features speedups

const perSec = (v) => `${Math.round(v).toLocaleString("en-GB")} per s`;

export default function PerformanceView() {
  const { data, error } = useApi("/api/results/performance");
  if (!data) return <LoadState error={error} />;
  if (!data.throughput) return <Missing what="benchmark results" command="python src/benchmark/stream_bench.py matrix" />;

  const tp = data.throughput;
  const maxBlocks = Math.max(...tp.map((r) => r.blocks));
  const baseCores = 8;
  const at = (pipeline, blocks, cores) => tp.find((r) => r.pipeline === pipeline && r.blocks === blocks && r.cores === cores);

  const ladder = [
    ...data.kafka.map((k) => ({ name: k.stage, value: k.per_sec, color: C.mist })),
    { name: "Spark, validate and window", value: at("ingest", maxBlocks, baseCores)?.rows_per_sec, color: C.pen },
    { name: "Spark, per-home features", value: at("features", maxBlocks, baseCores)?.rows_per_sec, color: C.ink },
  ].filter((r) => r.value);

  const sizes = [...new Set(tp.filter((r) => r.cores === baseCores).map((r) => r.rows))].sort((a, b) => a - b);
  const byEvents = sizes.map((rows) => {
    const row = { events: rows };
    for (const p of Object.keys(PIPELINES)) {
      row[p] = tp.find((r) => r.rows === rows && r.cores === baseCores && r.pipeline === p)?.processing_secs;
    }
    return row;
  });

  const cores = [...new Set(tp.filter((r) => r.blocks === maxBlocks).map((r) => r.cores))].sort((a, b) => a - b);
  const byCores = cores.map((n) => {
    const row = { cores: n, ideal: n, amdahl: +(1 / (SERIAL_SHARE + (1 - SERIAL_SHARE) / n)).toFixed(2) };
    for (const p of Object.keys(PIPELINES)) {
      const one = at(p, maxBlocks, cores[0]);
      const here = at(p, maxBlocks, n);
      if (one && here) row[p] = +(here.rows_per_sec / one.rows_per_sec).toFixed(2);
    }
    return row;
  });

  const triggers = [...new Set((data.latency || []).map((r) => r.trigger_secs))].sort((a, b) => a - b);
  const loads = [...new Set((data.latency || []).map((r) => r.blocks))].sort((a, b) => a - b);
  const byTrigger = triggers.map((t) => {
    const row = { trigger: t };
    for (const b of loads) {
      const r = data.latency.find((x) => x.trigger_secs === t && x.blocks === b);
      row[`p50_${b}`] = r?.latency_p50;
      row[`p95_${b}`] = r?.latency_p95;
    }
    return row;
  });
  const loadRate = (b) => data.latency.find((x) => x.blocks === b)?.send_rate_per_sec;

  return (
    <div className="report">
      <header className="report__head">
        <h2 className="report__title">Where the pipeline runs out of speed</h2>
        <p className="report__lede">
          Measured on one laptop in WSL 2, with Spark in local mode and a single Kafka broker. Every Spark run uses the
          same code as the live pipeline.
        </p>
      </header>

      <div className="panel">
        <h3 className="panel-title">Readings per second each stage can handle</h3>
        <ResponsiveContainer width="100%" height={230}>
          <BarChart data={ladder} layout="vertical" margin={{ top: 4, right: 110, bottom: 4, left: 8 }}>
            <XAxis type="number" hide />
            <YAxis type="category" dataKey="name" width={210} {...axis} axisLine={false} />
            <Bar dataKey="value" barSize={16} isAnimationActive={false}
              label={{ position: "right", fill: C.ink, fontSize: 12, formatter: perSec }}>
              {ladder.map((r) => <Cell key={r.name} fill={r.color} />)}
            </Bar>
          </BarChart>
        </ResponsiveContainer>
        <p className="panel-note">
          Kafka is not the limit. The per-home feature step, written in Python, is the slowest stage by roughly ten
          times.
        </p>
      </div>

      <div className="duo">
        <div className="panel">
          <h3 className="panel-title">Time to process a backlog, by size ({baseCores} cores)</h3>
          <Key items={Object.values(PIPELINES).map((p) => ({ label: p.label, color: p.color }))} />
          <ResponsiveContainer width="100%" height={240}>
            <LineChart data={byEvents} margin={{ top: 8, right: 16, bottom: 4, left: 4 }}>
              <CartesianGrid stroke={C.grid} />
              <XAxis dataKey="events" type="number" domain={[0, (max) => Math.ceil(max / 100000) * 100000]} {...axis}
                tickCount={7} tickFormatter={(v) => `${Math.round(v / 1000)}k`} />
              <YAxis {...axis} width={44} domain={[0, "auto"]} tickFormatter={(v) => `${v} s`} />
              <Tooltip content={<ChartTooltip labelFormat={(v) => `${v.toLocaleString("en-GB")} readings`}
                valueFormat={(v) => `${v.toFixed(1)} s`} />} />
              {Object.entries(PIPELINES).map(([k, p]) => (
                <Line key={k} dataKey={k} name={p.label} stroke={p.color} strokeWidth={2} dot={{ r: 3 }} isAnimationActive={false} />
              ))}
            </LineChart>
          </ResponsiveContainer>
          <p className="panel-note">
            Time grows in a straight line with the number of homes, on top of about 10 s of fixed start-up per run.
          </p>
        </div>

        <div className="panel">
          <h3 className="panel-title">Speed-up from more CPU cores</h3>
          <Key items={[...Object.values(PIPELINES).map((p) => ({ label: p.label, color: p.color })),
            { label: "Perfect scaling", color: C.grid, dash: "4 4" },
            { label: "Amdahl's law, 30% not parallel", color: C.amber, dash: "2 3" }]} />
          <ResponsiveContainer width="100%" height={240}>
            <LineChart data={byCores} margin={{ top: 8, right: 16, bottom: 4, left: 4 }}>
              <CartesianGrid stroke={C.grid} />
              <XAxis dataKey="cores" type="number" scale="log" domain={[1, cores[cores.length - 1]]} ticks={cores} {...axis}
                tickFormatter={(v) => `${v}`} />
              <YAxis {...axis} width={44} scale="log" domain={[1, cores[cores.length - 1]]} ticks={cores}
                tickFormatter={(v) => `${v}×`} />
              <Tooltip content={<ChartTooltip labelFormat={(v) => `${v} cores`} valueFormat={(v) => `${v}×`} />} />
              <Line dataKey="ideal" name="Perfect" stroke={C.grid} strokeWidth={2} strokeDasharray="4 4" dot={false} isAnimationActive={false} />
              <Line dataKey="amdahl" name="Amdahl" stroke={C.amber} strokeWidth={2} strokeDasharray="2 3" dot={false} isAnimationActive={false} />
              {Object.entries(PIPELINES).map(([k, p]) => (
                <Line key={k} dataKey={k} name={p.label} stroke={p.color} strokeWidth={2} dot={{ r: 3 }} isAnimationActive={false} />
              ))}
            </LineChart>
          </ResponsiveContainer>
          <p className="panel-note">
            Sixteen cores give under three times the speed. Part of each batch runs on one thread, which caps the gain.
          </p>
        </div>
      </div>

      {byTrigger.length > 0 && (
        <div className="panel">
          <h3 className="panel-title">Delay from sending a reading to its alert being computed</h3>
          <Key items={loads.flatMap((b, i) => [
            { label: `Median, ${loadRate(b)?.toLocaleString("en-GB")} readings/s`, color: i ? C.ink : C.pen, width: 2 },
            { label: `95th percentile, ${loadRate(b)?.toLocaleString("en-GB")} readings/s`, color: i ? C.ink : C.pen, dash: "4 3" },
          ])} />
          <ResponsiveContainer width="100%" height={260}>
            <LineChart data={byTrigger} margin={{ top: 8, right: 16, bottom: 16, left: 4 }}>
              <CartesianGrid stroke={C.grid} />
              <XAxis dataKey="trigger" type="number" domain={[0, "dataMax"]} ticks={triggers} {...axis}
                tickFormatter={(v) => `${v} s`}
                label={{ value: "Batch interval", position: "insideBottom", offset: -10, fill: C.pencil, fontSize: 12 }} />
              <YAxis {...axis} width={44} tickFormatter={(v) => `${v} s`} />
              <Tooltip content={<ChartTooltip labelFormat={(v) => `Batch every ${v} s`} valueFormat={(v) => `${v.toFixed(2)} s`} />} />
              {loads.map((b, i) => [
                <Line key={`p50_${b}`} dataKey={`p50_${b}`} name={`Median, ${b} block${b > 1 ? "s" : ""}`}
                  stroke={i ? C.ink : C.pen} strokeWidth={2} dot={{ r: 3 }} isAnimationActive={false} />,
                <Line key={`p95_${b}`} dataKey={`p95_${b}`} name={`95th percentile, ${b} block${b > 1 ? "s" : ""}`}
                  stroke={i ? C.ink : C.pen} strokeWidth={2} strokeDasharray="4 3" dot={{ r: 3 }} isAnimationActive={false} />,
              ])}
            </LineChart>
          </ResponsiveContainer>
          <p className="panel-note">
            The delay is about half the batch interval plus about a second of processing. Eight times more readings per
            second adds only a third of a second.
          </p>
        </div>
      )}
    </div>
  );
}
