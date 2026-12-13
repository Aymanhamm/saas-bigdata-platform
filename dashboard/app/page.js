import { Bars, Card, Stat, Table } from "../components/ui";
import { fmt, hhmm, load } from "../lib/data";

export const dynamic = "force-dynamic";

export default function Home() {
  const meta = load("meta", {});
  const batchCity = load("batch_city");
  const batchCat = load("batch_category");
  const kpi = load("kpi_city_10min");
  const cancel = load("cancel_rate");
  const sessions = load("courier_sessions");
  const metrics = load("stream_metrics");

  const lastWindow = kpi[0]?.window_start;
  const lastKpi = kpi.filter((r) => r.window_start === lastWindow);
  const totalRevenue = batchCity.reduce((s, r) => s + (r.revenue_mad || 0), 0);
  const lastM = metrics[metrics.length - 1] || {};

  return (
    <>
      <meta httpEquiv="refresh" content="30" />
      <h1>Commandes — indicateurs par ville</h1>
      <p className="sub">Export du {meta.exported_at || "—"} · rafraîchissement automatique toutes les 30 s</p>

      <div className="stats">
        <Stat label="CA historique livré (MAD)" value={fmt(totalRevenue)} />
        <Stat label="Débit streaming (lignes/s)" value={fmt(lastM.processed_rows_per_s, 1)} />
        <Stat label="Durée dernier micro-batch (ms)" value={fmt(lastM.batch_ms)} />
        <Stat label="Watermark courant" value={lastM.watermark ? hhmm(lastM.watermark) + " UTC" : "—"} />
      </div>

      <div className="grid">
        <Card title={`Gold · dernière fenêtre tumbling 10 min ${lastWindow ? `(${hhmm(lastWindow)} UTC)` : ""}`}
              note="Delta Lake lake/gold/kpi_city_10min — une fenêtre n'apparaît qu'une fois fermée par le watermark (10 min).">
          <Bars rows={lastKpi} label="city" value="revenue_mad" unit=" MAD" />
        </Card>
        <Card title="Historique batch · CA livré par ville" note="Parquet lake/silver/orders_history (Partie 3).">
          <Bars rows={batchCity} label="city" value="revenue_mad" />
        </Card>
        <Card title="Historique batch · CA par catégorie">
          <Bars rows={batchCat} label="category" value="revenue_mad" />
        </Card>
        <Card title="Taux d'annulation (fenêtre glissante 10 min / 5 min)">
          <Table rows={cancel.slice(0, 40)} cols={[
            { key: "window_start", label: "Début", render: hhmm }, { key: "city", label: "Ville" },
            { key: "created", label: "Créées" }, { key: "cancelled", label: "Annulées" },
            { key: "cancel_rate", label: "Taux", render: (v) => (v == null ? "–" : `${fmt(v * 100, 1)} %`) }]} />
        </Card>
        <Card title="KPI tumbling 10 min (toutes fenêtres)">
          <Table rows={kpi.slice(0, 60)} cols={[
            { key: "window_start", label: "Début", render: hhmm }, { key: "city", label: "Ville" },
            { key: "orders_created", label: "Commandes" }, { key: "orders_delivered", label: "Livrées" },
            { key: "revenue_mad", label: "CA (MAD)", digits: 2 }]} />
        </Card>
        <Card title="Sessions de travail des livreurs (session_window 5 min)">
          <Table rows={sessions.slice(0, 40)} cols={[
            { key: "courier_id", label: "Livreur" }, { key: "session_start", label: "Début", render: hhmm },
            { key: "session_end", label: "Fin", render: hhmm }, { key: "events", label: "Évén." },
            { key: "work_minutes", label: "Minutes", digits: 1 }]} />
        </Card>
      </div>
    </>
  );
}
