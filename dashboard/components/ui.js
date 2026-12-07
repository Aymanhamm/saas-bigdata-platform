import { fmt } from "../lib/data";

export function Card({ title, children, note }) {
  return (
    <section className="card">
      <h2>{title}</h2>
      {children}
      {note && <p className="note">{note}</p>}
    </section>
  );
}

export function Empty({ what }) {
  return <p className="empty">Pas encore de données pour {what}. Lancez le job correspondant puis export_dashboard.py.</p>;
}

/** Barres horizontales simples en SVG (aucune dépendance graphique). */
export function Bars({ rows, label, value, unit = "", digits = 0 }) {
  if (!rows?.length) return <Empty what="ce graphique" />;
  const max = Math.max(...rows.map((r) => Number(r[value]) || 0)) || 1;
  const h = 26;
  return (
    <svg className="bars" viewBox={`0 0 640 ${rows.length * h}`} role="img">
      {rows.map((r, i) => {
        const w = ((Number(r[value]) || 0) / max) * 400;
        return (
          <g key={i} transform={`translate(0 ${i * h})`}>
            <text x="130" y="17" textAnchor="end">{r[label]}</text>
            <rect x="140" y="4" width={w} height="16" rx="3" />
            <text x={146 + w} y="17" className="val">{fmt(r[value], digits)}{unit}</text>
          </g>
        );
      })}
    </svg>
  );
}

export function Table({ rows, cols }) {
  if (!rows?.length) return <Empty what="ce tableau" />;
  return (
    <div className="tablewrap">
      <table>
        <thead>
          <tr>{cols.map((c) => <th key={c.key}>{c.label}</th>)}</tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>
              {cols.map((c) => (
                <td key={c.key} className={typeof r[c.key] === "number" ? "num" : ""}>
                  {c.render ? c.render(r[c.key], r) : typeof r[c.key] === "number" ? fmt(r[c.key], c.digits ?? 0) : String(r[c.key] ?? "")}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function Stat({ label, value }) {
  return (
    <div className="stat">
      <div className="statval">{value}</div>
      <div className="statlabel">{label}</div>
    </div>
  );
}
