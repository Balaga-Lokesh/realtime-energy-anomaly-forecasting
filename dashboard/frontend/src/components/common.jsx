export function ChartTooltip({ active, payload, label, labelFormat, valueFormat = (v) => v }) {
  if (!active || !payload?.length) return null;
  return (
    <div className="tooltip">
      {label != null && <p className="tooltip__label">{labelFormat ? labelFormat(label) : label}</p>}
      {payload
        .filter((p) => p.value != null)
        .map((p) => (
          <p key={p.dataKey} className="tooltip__row">
            <span className="tooltip__swatch" style={{ background: p.color || p.stroke || p.fill }} />
            {p.name}: <strong>{valueFormat(p.value, p)}</strong>
          </p>
        ))}
    </div>
  );
}

export function Key({ items }) {
  return (
    <ul className="key">
      {items.map((it) => (
        <li key={it.label} className="key__item">
          <svg width="26" height="10" aria-hidden="true">
            {it.dot ? (
              <circle cx="13" cy="5" r="4" fill={it.color} />
            ) : (
              <line x1="1" y1="5" x2="25" y2="5" stroke={it.color} strokeWidth={it.width || 2} strokeDasharray={it.dash} />
            )}
          </svg>
          {it.label}
        </li>
      ))}
    </ul>
  );
}

export function Missing({ what, command }) {
  return (
    <div className="notice">
      <p className="notice__title">No {what} yet.</p>
      <p>
        Run <code>{command}</code> in WSL, then reload this page.
      </p>
    </div>
  );
}

export function LoadState({ error }) {
  if (error) {
    return (
      <div className="notice notice--error">
        <p className="notice__title">Couldn't load this view.</p>
        <p>{error}. Check that the API is running (<code>uvicorn app:app</code> in <code>dashboard/backend</code>).</p>
      </div>
    );
  }
  return <p className="loading">Loading…</p>;
}
