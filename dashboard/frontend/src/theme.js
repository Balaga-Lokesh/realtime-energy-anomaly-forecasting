// Chart colours; keep in sync with the CSS custom properties in styles.css.
export const C = {
  paper: "#EDF1F3",
  grid: "#D3DCE2",
  ink: "#14233C",
  pencil: "#5F7489",
  pen: "#2F6FB3",
  amber: "#D98A00",
  carmine: "#B0282E",
  teal: "#2E7D74",
  mist: "#9AA9B7",
};

export const axis = {
  stroke: C.pencil,
  tick: { fill: C.pencil, fontSize: 12, fontFamily: "Archivo, system-ui, sans-serif" },
  tickLine: false,
};

export const MODEL_STYLE = {
  gbt: { label: "Gradient-boosted trees", color: C.ink, width: 3 },
  random_forest: { label: "Random forest", color: C.pen, width: 2 },
  linear_regression: { label: "Linear regression", color: C.teal, width: 2 },
  persistence: { label: "Last reading (persistence)", color: C.mist, width: 2, dash: "6 4" },
  seasonal_naive_day: { label: "Same time yesterday", color: C.mist, width: 2, dash: "2 4" },
  seasonal_naive_week: { label: "Same time last week", color: C.pencil, width: 1.5, dash: "1 3" },
};
