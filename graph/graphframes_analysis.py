"""
Partie 6 - Analyse du graphe utilisateurs -> roles -> ressources avec GraphFrames (PySpark).

  python3 /workspace/graph/generate_graph_data.py
  spark-submit /workspace/graph/graphframes_analysis.py

Sorties :
  lake/silver/graph/{vertices,edges}            Parquet (entree commune pour GraphX)
  lake/gold/graph_analysis/<table>/tenant_id=.. indicateurs et motifs, separes par tenant
  results/part6_*.md|png|json                   preuves pour le rapport et donnees du dashboard
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, "/workspace/jobs")
from graphframes import GraphFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, RESULTS, df_to_markdown, get_spark, save_json, save_text, timed  # noqa: E402

DATA = Path("/workspace/data/graph")
GA = f"{LAKE}/gold/graph_analysis"
ALLOWED_CROSS_TENANT = set()          # (src_tenant, dst_tenant) explicitement autorises ; aucun ici

# Seuils explicites des regles d'alerte
MAX_ROLES_PER_USER = 4                 # cumul de roles
REACH_RATIO = 0.60                     # ressource joignable (via roles) par > 60 % des utilisateurs du tenant
ACCESS_Z = 3.0                         # concentration d'acces : in-degree ACCESSED > moyenne + 3 ecarts-types

spark = get_spark("P6-graphframes")
spark.sparkContext.setCheckpointDir(f"{LAKE}/checkpoints/graphframes")
t = {}
md = ["# Partie 6 - GraphFrames\n"]

# ---------------------------------------------------------------- 1-2. chargement + GraphFrame
v = (spark.read.option("header", True).csv(f"file://{DATA}/vertices.csv"))
e = (spark.read.option("header", True).csv(f"file://{DATA}/edges.csv")
     .withColumn("weight", F.col("weight").cast("int")))
# Parquet commun aux deux analyses (GraphX lira exactement les memes tables)
v.write.mode("overwrite").parquet(f"{LAKE}/silver/graph/vertices")
e.write.mode("overwrite").parquet(f"{LAKE}/silver/graph/edges")
v = spark.read.parquet(f"{LAKE}/silver/graph/vertices").cache()
e = spark.read.parquet(f"{LAKE}/silver/graph/edges").cache()

# Unicite des identifiants (aucune collision entre tenants)
dup_ids = v.groupBy("id").count().filter("count > 1").count()
assert dup_ids == 0, f"{dup_ids} identifiants en collision"

g = GraphFrame(v, e)
md.append(f"Sommets : {g.vertices.count()} - aretes : {g.edges.count()} - identifiants en collision : {dup_ids}\n")

vt = v.select(F.col("id").alias("vid"), F.col("tenant_id").alias("vtenant"), F.col("type").alias("vtype"))
edges_t = (e.join(vt.withColumnRenamed("vid", "src").withColumnRenamed("vtenant", "src_tenant")
                    .withColumnRenamed("vtype", "src_type"), "src")
            .join(vt.withColumnRenamed("vid", "dst").withColumnRenamed("vtenant", "dst_tenant")
                    .withColumnRenamed("vtype", "dst_type"), "dst"))

tenant_vertices = v.groupBy("tenant_id").pivot("type", ["user", "role", "resource"]).count()
tenant_edges = e.groupBy("tenant_id").pivot("relationship", ["HAS_ROLE", "CAN_ACCESS", "ACCESSED"]).count()
tenant_stats = tenant_vertices.join(tenant_edges, "tenant_id").orderBy("tenant_id")
md.append("## Sommets et aretes par tenant\n" + df_to_markdown(tenant_stats))

# Controle d'isolation : aretes dont les extremites appartiennent a deux tenants differents
cross = edges_t.filter(F.col("src_tenant") != F.col("dst_tenant"))
allowed = F.lit(False)
for s, d in ALLOWED_CROSS_TENANT:
    allowed = allowed | ((F.col("src_tenant") == s) & (F.col("dst_tenant") == d))
cross = cross.withColumn("authorized", allowed)
n_cross = cross.count()
md.append(f"\n## Relations inter-tenant : {n_cross} (non autorisees : {cross.filter(~F.col('authorized')).count()})\n")
md.append(df_to_markdown(cross.select("src", "relationship", "dst", "src_tenant", "dst_tenant", "authorized")))

# ---------------------------------------------------------------- 3. motifs
with timed("gf_motif_user_role_resource", t):
    chains = (g.find("(u)-[e1]->(r); (r)-[e2]->(res)")
              .filter("u.type = 'user' AND e1.relationship = 'HAS_ROLE' AND "
                      "r.type = 'role' AND e2.relationship = 'CAN_ACCESS' AND res.type = 'resource'")
              .select(F.col("u.id").alias("user"), F.col("u.tenant_id").alias("user_tenant"),
                      F.col("r.id").alias("role"), F.col("res.id").alias("resource"),
                      F.col("res.tenant_id").alias("resource_tenant"), F.col("res.attribute").alias("sensitivity")))
    chains = chains.cache()
    n_chains = chains.count()
md.append(f"\n## Motif (u)-[HAS_ROLE]->(r)-[CAN_ACCESS]->(res) : {n_chains} chaines\n")
md.append(df_to_markdown(chains.groupBy("user_tenant").agg(
    F.count("*").alias("chaines"), F.countDistinct("user").alias("utilisateurs"),
    F.countDistinct("resource").alias("ressources")).orderBy("user_tenant")))
md.append("\nExemple :\n" + df_to_markdown(chains.orderBy("user", "role", "resource"), 8))

effective = chains.select("user", "resource").distinct()

# Motif : acces observe sans chaine d'autorisation (acces "fantome")
accessed = g.find("(u)-[a]->(res)").filter("a.relationship = 'ACCESSED'").select(
    F.col("u.id").alias("user"), F.col("res.id").alias("resource"), F.col("u.tenant_id").alias("tenant_id"))
shadow = accessed.join(effective, ["user", "resource"], "left_anti").distinct()

# ---------------------------------------------------------------- degres
with timed("gf_degrees_full_graph", t):
    deg = (g.degrees.join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left")
           .fillna(0, ["inDegree", "outDegree"]).join(v.select("id", "tenant_id", "type", "name"), "id"))
    deg = deg.cache()
    deg.count()

roles_per_user = (e.filter("relationship = 'HAS_ROLE'").groupBy(F.col("src").alias("id")).agg(F.count("*").alias("n_roles")))
users_per_tenant = v.filter("type = 'user'").groupBy("tenant_id").agg(F.count("*").alias("n_users"))
reach = (effective.groupBy(F.col("resource").alias("id")).agg(F.countDistinct("user").alias("users_with_access"))
         .join(v.select("id", "tenant_id"), "id").join(users_per_tenant, "tenant_id")
         .withColumn("reach_ratio", F.round(F.col("users_with_access") / F.col("n_users"), 3)))
acc_in = (e.filter("relationship = 'ACCESSED'").groupBy(F.col("dst").alias("id"))
          .agg(F.countDistinct("src").alias("distinct_accessors")).join(v.select("id", "tenant_id"), "id"))
acc_stats = acc_in.groupBy("tenant_id").agg(F.avg("distinct_accessors").alias("mu"),
                                            F.stddev("distinct_accessors").alias("sigma"))

md.append("\n## Utilisateurs cumulant le plus de roles\n" + df_to_markdown(
    roles_per_user.join(v.select("id", "tenant_id"), "id").orderBy(F.desc("n_roles")), 8))
md.append("\n## Ressources les plus accessibles (in-degree ACCESSED)\n" + df_to_markdown(
    acc_in.orderBy(F.desc("distinct_accessors")), 8))

# ---------------------------------------------------------------- degres par sous-graphe de tenant (comparaison GraphX)
tenants = sorted(r.tenant_id for r in v.select("tenant_id").distinct().collect())
with timed("gf_degrees_per_tenant", t):
    per_tenant = None
    for tn in tenants:
        sub = g.filterVertices(F.col("tenant_id") == tn)          # supprime aussi les aretes inter-tenant
        d = (sub.degrees.join(sub.inDegrees, "id", "left").join(sub.outDegrees, "id", "left")
             .fillna(0, ["inDegree", "outDegree"]).withColumn("tenant_id", F.lit(tn)))
        per_tenant = d if per_tenant is None else per_tenant.unionByName(d)
    per_tenant = per_tenant.cache()
    per_tenant.count()
per_tenant.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GA}/gf_degrees_tenant")

# ---------------------------------------------------------------- 6. anomalies (regles et seuils explicites)
an_roles = (roles_per_user.filter(F.col("n_roles") >= MAX_ROLES_PER_USER).join(v.select("id", "tenant_id"), "id")
            .select("tenant_id", F.col("id").alias("entity_id"), F.lit("many_roles").alias("rule"),
                    F.col("n_roles").cast("double").alias("value"), F.lit(float(MAX_ROLES_PER_USER)).alias("threshold"),
                    F.concat(F.lit("utilisateur avec "), F.col("n_roles"), F.lit(" roles (>= seuil)")).alias("reason")))
an_reach = (reach.filter(F.col("reach_ratio") > REACH_RATIO)
            .select("tenant_id", F.col("id").alias("entity_id"), F.lit("wide_permission").alias("rule"),
                    F.col("reach_ratio").alias("value"), F.lit(REACH_RATIO).alias("threshold"),
                    F.concat(F.lit("ressource autorisee a "), F.col("users_with_access"), F.lit(" utilisateurs sur "),
                             F.col("n_users")).alias("reason")))
an_conc = (acc_in.join(acc_stats, "tenant_id")
           .withColumn("limit", F.col("mu") + ACCESS_Z * F.col("sigma"))
           .filter(F.col("distinct_accessors") > F.col("limit"))
           .select("tenant_id", F.col("id").alias("entity_id"), F.lit("access_concentration").alias("rule"),
                   F.col("distinct_accessors").cast("double").alias("value"), F.round("limit", 2).alias("threshold"),
                   F.concat(F.lit("accedee par "), F.col("distinct_accessors"),
                            F.lit(" utilisateurs (moyenne + 3 sigma du tenant)")).alias("reason")))
an_cross = (cross.filter(~F.col("authorized"))
            .select(F.col("src_tenant").alias("tenant_id"), F.col("src").alias("entity_id"),
                    F.lit("cross_tenant").alias("rule"), F.lit(1.0).alias("value"), F.lit(0.0).alias("threshold"),
                    F.concat(F.col("relationship"), F.lit(" vers "), F.col("dst"), F.lit(" (tenant "),
                             F.col("dst_tenant"), F.lit(")")).alias("reason")))
an_shadow = shadow.select("tenant_id", F.col("user").alias("entity_id"), F.lit("access_without_permission").alias("rule"),
                          F.lit(1.0).alias("value"), F.lit(0.0).alias("threshold"),
                          F.concat(F.lit("acces a "), F.col("resource"), F.lit(" sans role l'autorisant")).alias("reason"))
anomalies = an_roles.unionByName(an_reach).unionByName(an_conc).unionByName(an_cross).unionByName(an_shadow).cache()
md.append(f"\n## Cas inhabituels ({anomalies.count()})\n"
          f"Seuils : roles >= {MAX_ROLES_PER_USER} ; reach > {REACH_RATIO} ; acces > moyenne + {ACCESS_Z} sigma ; "
          f"toute arete inter-tenant non autorisee ; tout acces sans chaine d'autorisation.\n\n"
          + df_to_markdown(anomalies.orderBy("tenant_id", "rule", "entity_id"), 60))

# Pertinence des regles : comparaison avec la verite terrain injectee
truth = json.loads((DATA / "injected_anomalies.json").read_text())
found = {(r.entity_id, r.rule) for r in anomalies.select("entity_id", "rule").collect()}
kind_to_rule = {"many_roles": "many_roles", "access_concentration": "access_concentration",
                "cross_tenant": "cross_tenant", "access_without_permission": "access_without_permission"}
tp = [a for a in truth if (a["id"], kind_to_rule[a["kind"]]) in found]
injected = {(a["id"], kind_to_rule[a["kind"]]) for a in truth}
fp = sorted(f for f in found if f not in injected)
md.append(f"\n## Evaluation des regles\nAnomalies injectees detectees : {len(tp)}/{len(truth)} (rappel "
          f"{len(tp) / len(truth):.0%}). Alertes hors verite terrain : {len(fp)} "
          f"(a analyser : ce ne sont pas forcement des fraudes, ex. role admin legitimement large).\n")
md.append("\n".join(f"- {x}" for x in fp[:20]) + "\n")

# ---------------------------------------------------------------- 7. restitution Parquet par tenant
deg.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GA}/gf_degrees")
tenant_stats.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GA}/tenant_stats")
anomalies.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GA}/anomalies")
chains.withColumnRenamed("user_tenant", "tenant_id").write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GA}/motif_user_role_resource")
cross.write.mode("overwrite").partitionBy("src_tenant").parquet(f"{GA}/cross_tenant_edges")
reach.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GA}/resource_reach")

# ---------------------------------------------------------------- visualisation d'un sous-graphe (voisinage de acme:u:0007)
focus = "acme:u:0007"
ego_edges = edges_t.filter((F.col("src") == focus) |
                           F.col("src").isin([r.dst for r in e.filter((F.col("src") == focus) &
                                                                       (F.col("relationship") == "HAS_ROLE")).collect()]))
ego = [r.asDict() for r in ego_edges.select("src", "dst", "relationship", "src_type", "dst_type").collect()]
try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import networkx as nx

    G = nx.DiGraph()
    for r in ego:
        G.add_node(r["src"], type=r["src_type"])
        G.add_node(r["dst"], type=r["dst_type"])
        G.add_edge(r["src"], r["dst"], rel=r["relationship"])
    pos = nx.spring_layout(G, seed=3, k=0.9)
    colors = {"user": "#d1495b", "role": "#edae49", "resource": "#00798c"}
    plt.figure(figsize=(12, 9))
    nx.draw_networkx_edges(G, pos, alpha=0.35, arrows=True, arrowsize=8)
    nx.draw_networkx_nodes(G, pos, node_size=[900 if n == focus else 260 for n in G],
                           node_color=[colors[G.nodes[n]["type"]] for n in G])
    nx.draw_networkx_labels(G, pos, labels={n: n.split(":", 1)[1] for n in G if G.nodes[n]["type"] != "resource" or G.degree(n) > 2},
                            font_size=7)
    plt.title(f"Sous-graphe : {focus} -> roles -> ressources (rouge=user, jaune=role, bleu=ressource)")
    plt.axis("off")
    plt.tight_layout()
    plt.savefig(RESULTS / "part6_subgraph_acme_u0007.png", dpi=130)
    layout = {n: [round(float(x), 4), round(float(y), 4)] for n, (x, y) in pos.items()}
    save_json("part6_subgraph.json", {"focus": focus,
                                       "nodes": [{"id": n, "type": G.nodes[n]["type"], "x": layout[n][0], "y": layout[n][1]} for n in G],
                                       "edges": [{"src": a, "dst": b, "rel": d["rel"]} for a, b, d in G.edges(data=True)]})
except ImportError as exc:
    print("Visualisation ignoree :", exc)

md.append(f"\n## Temps GraphFrames (s)\n{t}\n")
save_text("part6_graphframes.md", "\n".join(md))
save_json("part6_graphframes_timings.json", t)
print("\n".join(md))
spark.stop()
