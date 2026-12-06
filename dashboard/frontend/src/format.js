// Reading times are the dataset's own clock, stored as UTC epoch ms; always format in UTC so they never shift.
const clock = new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", hour: "2-digit", minute: "2-digit" });
const day = new Intl.DateTimeFormat("en-GB", {
  timeZone: "UTC", weekday: "short", day: "numeric", month: "short", year: "numeric",
});
const dayShort = new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", weekday: "short", day: "numeric", month: "short" });

export const fmtClock = (ms) => clock.format(ms);
export const fmtDay = (ms) => day.format(ms);
export const fmtDayShort = (ms) => dayShort.format(ms);
export const fmtDayTime = (ms) => `${dayShort.format(ms)}, ${clock.format(ms)}`;

export const fmtInt = (n) => (n == null ? "–" : Math.round(n).toLocaleString("en-GB"));
export const fmtKwh = (n, digits = 2) => (n == null ? "–" : `${n.toFixed(digits)} kWh`);
export const fmtPct = (x, digits = 1) => (x == null ? "–" : `${(x * 100).toFixed(digits)}%`);

export function fmtAgo(seconds) {
  if (seconds == null) return "never";
  if (seconds < 60) return `${Math.max(0, Math.round(seconds))} s ago`;
  if (seconds < 3600) return `${Math.round(seconds / 60)} min ago`;
  return `${Math.round(seconds / 3600)} h ago`;
}

// Midnight-aligned tick marks for time axes.
export function dayTicks(min, max, stepHours) {
  const step = stepHours * 3600 * 1000;
  const ticks = [];
  for (let t = Math.ceil(min / step) * step; t <= max; t += step) ticks.push(t);
  return ticks;
}
