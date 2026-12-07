const COLORS = { user: "#d1495b", role: "#edae49", resource: "#00798c" };

/** Dessine le sous-graphe exporté (positions calculées par networkx dans graphframes_analysis.py). */
export default function GraphView({ data }) {
  if (!data?.nodes?.length) return <p className="empty">Sous-graphe non disponible : lancez graph/graphframes_analysis.py.</p>;
  const W = 760, H = 520, pad = 30;
  const xs = data.nodes.map((n) => n.x), ys = data.nodes.map((n) => n.y);
  const [x0, x1, y0, y1] = [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)];
  const px = (x) => pad + ((x - x0) / (x1 - x0 || 1)) * (W - 2 * pad);
  const py = (y) => pad + ((y - y0) / (y1 - y0 || 1)) * (H - 2 * pad);
  const pos = Object.fromEntries(data.nodes.map((n) => [n.id, [px(n.x), py(n.y)]]));
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="graph" role="img" aria-label={`Sous-graphe de ${data.focus}`}>
      {data.edges.map((e, i) => (
        <line key={i} x1={pos[e.src][0]} y1={pos[e.src][1]} x2={pos[e.dst][0]} y2={pos[e.dst][1]}
              className={`edge ${e.rel}`} />
      ))}
      {data.nodes.map((n) => (
        <g key={n.id}>
          <circle cx={pos[n.id][0]} cy={pos[n.id][1]} r={n.id === data.focus ? 11 : n.type === "role" ? 7 : 4.5}
                  fill={COLORS[n.type]}>
            <title>{n.id}</title>
          </circle>
          {n.type !== "resource" && (
            <text x={pos[n.id][0] + 9} y={pos[n.id][1] + 4} className="glabel">{n.id.split(":").slice(1).join(":")}</text>
          )}
        </g>
      ))}
    </svg>
  );
}
