import GraphView from "../../components/GraphView";
import { Card, Table } from "../../components/ui";
import { fmt, load } from "../../lib/data";

export const dynamic = "force-dynamic";

export default function GraphPage({ searchParams }) {
  const tenants = load("graph_tenants");
  const anomalies = load("graph_anomalies");
  const pagerank = load("graph_top_pagerank");
  const subgraph = load("subgraph", null);
  const ids = tenants.map((t) => t.tenant_id);
  const tenant = ids.includes(searchParams?.tenant) ? searchParams.tenant : ids[0];

  // Séparation par tenant : on n'affiche que les lignes du tenant sélectionné
  const t = tenants.find((x) => x.tenant_id === tenant) || {};
  const an = anomalies.filter((a) => a.tenant_id === tenant);
  const pr = pagerank.filter((p) => p.tenant_id === tenant);

  return (
    <>
      <h1>Graphe utilisateurs → rôles → ressources</h1>
      <p className="sub">Résultats GraphFrames (motifs, degrés, règles) et GraphX (pageRank, composantes), filtrés par tenant.</p>
      <nav className="tabs">
        {ids.map((id) => <a key={id} href={`/graph?tenant=${id}`} className={id === tenant ? "on" : ""}>{id}</a>)}
      </nav>
      {!ids.length && <p className="empty">Aucune donnée : lancez la Partie 6 puis jobs/export_dashboard.py.</p>}

      {ids.length > 0 && (
        <div className="stats">
          {["user", "role", "resource", "HAS_ROLE", "CAN_ACCESS", "ACCESSED"].map((k) => (
            <div className="stat" key={k}><div className="statval">{fmt(t[k])}</div><div className="statlabel">{k}</div></div>
          ))}
          <div className="stat"><div className="statval">{an.length}</div><div className="statlabel">alertes</div></div>
        </div>
      )}

      <div className="grid">
        <Card title={`Cas inhabituels — ${tenant ?? ""}`}
              note="Règles à seuils explicites ; une alerte est une piste d'analyse, pas une preuve de fraude.">
          <Table rows={an} cols={[
            { key: "rule", label: "Règle", render: (v) => <span className="badge">{v}</span> },
            { key: "entity_id", label: "Entité" }, { key: "reason", label: "Motif" }]} />
        </Card>
        <Card title={`Centralité (pageRank GraphX) — ${tenant ?? ""}`}>
          <Table rows={pr} cols={[
            { key: "id", label: "Sommet" }, { key: "vtype", label: "Type" },
            { key: "degree", label: "Degré" }, { key: "pagerank", label: "pageRank", digits: 3 }]} />
        </Card>
        <Card title={`Sous-graphe : ${subgraph?.focus ?? "—"}`} note="Rouge = utilisateur, jaune = rôle, bleu = ressource.">
          <GraphView data={subgraph} />
        </Card>
      </div>
    </>
  );
}
