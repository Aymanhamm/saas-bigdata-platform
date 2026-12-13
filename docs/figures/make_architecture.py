"""Schema d'architecture de la plateforme (docs/figures/architecture.png)."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

fig, ax = plt.subplots(figsize=(13, 5.6), dpi=160)
ax.set_xlim(0, 13); ax.set_ylim(0, 5.6); ax.axis("off")

def box(x, y, w, h, title, sub="", fc="#e8f0fb", ec="#2b5797"):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
                                fc=fc, ec=ec, lw=1.4))
    ax.text(x + w / 2, y + h - 0.28, title, ha="center", va="top", fontsize=10.5, weight="bold", color="#1b2a41")
    if sub:
        ax.text(x + w / 2, y + h - 0.62, sub, ha="center", va="top", fontsize=8.3, color="#33415c", linespacing=1.35)

def arrow(x1, y1, x2, y2, label=""):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="-|>", lw=1.4, color="#444"))
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, label, ha="center", fontsize=7.8, color="#444")

# conteneur docker compose
ax.add_patch(FancyBboxPatch((2.35, 0.25), 8.45, 5.05, boxstyle="round,pad=0.02,rounding_size=0.15",
                            fc="#fafafa", ec="#9aa5b1", lw=1, ls="--"))
ax.text(2.5, 5.12, "docker compose (réseau saas-bigdata)", fontsize=8.5, color="#5c6b7a", style="italic")

box(0.15, 3.0, 1.95, 1.55, "producer.py", "commandes simulées\n20 évt/s, ~5 % en retard,\n~2 % de doublons", fc="#fff4e5", ec="#c77700")
box(0.15, 0.7, 1.95, 1.55, "Données de réf.", "orders_history.jsonl\nrestaurants.json\ngraphe multi-tenant", fc="#fff4e5", ec="#c77700")

box(2.6, 3.0, 1.95, 1.55, "Kafka 3.8 (KRaft)", "topic orders\n3 partitions\ngroupe orders-pipeline", fc="#fde8e8", ec="#b42318")

box(4.85, 2.35, 2.9, 2.75, "Spark 3.5.3 standalone", "Master :7077\n2 Workers × 2 cœurs\n\nRDD · Spark SQL · Structured\nStreaming · Delta Lake\nGraphFrames · GraphX (Scala)", fc="#e8f5e9", ec="#2e7d32")
box(4.85, 1.0, 2.9, 1.15, "Jupyter / Driver", "spark-submit, spark-shell\nHistory Server :18080")

box(8.05, 0.5, 2.55, 4.6, "MinIO (S3A) - lake", "", fc="#eef2ff", ec="#3949ab")
for i, (t, s) in enumerate([("Bronze", "brut JSON / JSONL"), ("Silver", "Parquet nettoyé\ncity / date"),
                            ("Gold", "Delta (KPI fenêtres)\ngraph_analysis/ par tenant")]):
    y = 3.55 - i * 1.05
    ax.add_patch(FancyBboxPatch((8.25, y), 2.15, 0.85, boxstyle="round,pad=0.02,rounding_size=0.08",
                                fc=["#d7ccc8", "#eceff1", "#fff8e1"][i], ec="#8d6e63", lw=1))
    ax.text(9.325, y + 0.62, t, ha="center", fontsize=9.5, weight="bold")
    ax.text(9.325, y + 0.36, s, ha="center", va="top", fontsize=7.4, linespacing=1.2)
ax.text(9.325, 0.95, "checkpoints/ (offsets, commits, state)", ha="center", fontsize=7.2, color="#3949ab")

box(10.95, 2.6, 1.9, 1.95, "Next.js", "tableau de bord\nKPI villes\ngraphe par tenant", fc="#f3e5f5", ec="#6a1b9a")

arrow(2.1, 3.78, 2.6, 3.78, "")
arrow(4.55, 3.78, 4.85, 3.78, "")
arrow(2.1, 0.68, 8.05, 0.68, "")
ax.text(5.9, 1.97, "", fontsize=7)
arrow(7.75, 3.9, 8.05, 3.9, "")
arrow(7.75, 2.9, 8.05, 2.9, "")
arrow(10.6, 3.55, 10.95, 3.55, "")
ax.text(10.78, 3.75, "JSON", ha="center", fontsize=7.4, color="#444")
ax.text(2.35, 3.95, "JSON", ha="center", fontsize=7.4, color="#444")
ax.text(4.7, 3.95, "readStream", ha="center", fontsize=7.4, color="#444")
ax.text(4.0, 0.77, "mc cp  →  lake/bronze/  (batch, Parties 2, 3, 6)", fontsize=7.4, color="#444")

plt.tight_layout()
plt.savefig("docs/figures/architecture.png", bbox_inches="tight", facecolor="white")
print("ok")
