"""
Genere le graphe multi-tenant utilisateurs -> roles -> ressources (Partie 6).

Sorties (data/graph/) :
  vertices.csv  : id, tenant_id, type (user|role|resource), name, attribute
  edges.csv     : src, dst, relationship (HAS_ROLE|CAN_ACCESS|ACCESSED), tenant_id, weight
  injected_anomalies.json : verite terrain des anomalies injectees (pour evaluer les regles d'alerte)

Identifiants stables et prefixes par tenant (ex. "acme:u:0007") => aucune collision entre clients.
"""
import argparse
import csv
import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TENANTS = {"acme": 110, "globex": 90, "initech": 70, "umbrella": 60}   # tenant -> nb utilisateurs
ROLES = {
    # role: (poids d'attribution, part des ressources accessibles)
    "viewer": (40, 0.15),
    "analyst": (20, 0.25),
    "developer": (18, 0.30),
    "support": (12, 0.20),
    "billing_manager": (5, 0.12),
    "hr_manager": (3, 0.10),
    "devops": (5, 0.35),
    "admin": (2, 0.80),
}
RESOURCE_KINDS = ["database", "dashboard", "api", "bucket", "invoice_module", "crm_record", "report", "secret_vault"]
SENSITIVE = {"database", "secret_vault", "invoice_module"}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--out", default=str(ROOT / "data" / "graph"))
    a = p.parse_args()
    rnd = random.Random(a.seed)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    vertices, edges = [], []
    can_access = {}      # (tenant, role) -> set(resources)
    user_roles = {}      # user -> set(roles)

    for tenant, n_users in TENANTS.items():
        n_res = int(n_users * 0.4)
        resources = []
        for i in range(1, n_res + 1):
            kind = rnd.choice(RESOURCE_KINDS)
            rid = f"{tenant}:res:{i:03d}"
            resources.append(rid)
            vertices.append([rid, tenant, "resource", f"{kind}-{i:03d}",
                             "sensitive" if kind in SENSITIVE else "standard"])
        # 2 ressources orphelines (aucun role) => composantes isolees pour connectedComponents
        orphans = resources[-2:]
        assignable = resources[:-2]

        for role, (_, share) in ROLES.items():
            rid = f"{tenant}:r:{role}"
            vertices.append([rid, tenant, "role", role, ""])
            k = max(1, int(len(assignable) * share))
            targets = set(rnd.sample(assignable, k))
            can_access[(tenant, role)] = targets
            for res in sorted(targets):
                edges.append([rid, res, "CAN_ACCESS", tenant, 1])

        role_names = list(ROLES)
        weights = [ROLES[r][0] for r in role_names]
        for i in range(1, n_users + 1):
            uid = f"{tenant}:u:{i:04d}"
            vertices.append([uid, tenant, "user", f"user{i:04d}@{tenant}.example", rnd.choice(["fr", "en", "ar"])])
            roles = set(rnd.choices(role_names, weights, k=rnd.choice([1, 1, 1, 2, 2, 3])))
            user_roles[uid] = roles
            for r in sorted(roles):
                edges.append([uid, f"{tenant}:r:{r}", "HAS_ROLE", tenant, 1])
            # acces effectifs observes (logs) : sous-ensemble des ressources autorisees
            allowed = sorted(set().union(*(can_access[(tenant, r)] for r in roles)))
            for res in rnd.sample(allowed, min(len(allowed), rnd.randint(1, 6))):
                edges.append([uid, res, "ACCESSED", tenant, rnd.randint(1, 40)])
        _ = orphans

    anomalies = []

    # A1 - accumulation de privileges : un utilisateur acme cumule 6 roles
    u = "acme:u:0007"
    for r in ["admin", "devops", "billing_manager", "hr_manager", "developer", "analyst"]:
        if r not in user_roles[u]:
            edges.append([u, f"acme:r:{r}", "HAS_ROLE", "acme", 1])
    anomalies.append({"id": u, "tenant_id": "acme", "kind": "many_roles"})

    # A2 - concentration d'acces : une ressource globex accedee par ~75 % des utilisateurs
    hot = "globex:res:013"
    # acces legitime (via des roles tres repandus) mais anormalement concentre
    for r in ["viewer", "analyst", "developer", "support"]:
        if hot not in can_access[("globex", r)]:
            can_access[("globex", r)].add(hot)
            edges.append([f"globex:r:{r}", hot, "CAN_ACCESS", "globex", 1])
    for i in range(1, TENANTS["globex"] + 1):
        uid = f"globex:u:{i:04d}"
        if user_roles[uid] & {"viewer", "analyst", "developer", "support"} and rnd.random() < 0.85:
            edges.append([f"globex:u:{i:04d}", hot, "ACCESSED", "globex", rnd.randint(1, 15)])
    anomalies.append({"id": hot, "tenant_id": "globex", "kind": "access_concentration"})

    # A3 - liens inter-tenant non autorises
    edges.append(["initech:u:0012", "umbrella:r:admin", "HAS_ROLE", "initech", 1])
    anomalies.append({"id": "initech:u:0012", "tenant_id": "initech", "kind": "cross_tenant"})
    edges.append(["acme:r:support", "globex:res:004", "CAN_ACCESS", "acme", 1])
    anomalies.append({"id": "acme:r:support", "tenant_id": "acme", "kind": "cross_tenant"})

    # A4 - acces "fantome" : acces observe sans aucune chaine user -> role -> ressource
    for uid, res in [("umbrella:u:0021", "umbrella:res:002"), ("umbrella:u:0033", "umbrella:res:005")]:
        allowed = set().union(*(can_access[("umbrella", r)] for r in user_roles[uid]))
        if res in allowed:   # choisir une ressource vraiment non autorisee pour cet utilisateur
            all_res = [f"umbrella:res:{i:03d}" for i in range(1, int(TENANTS["umbrella"] * 0.4) + 1)]
            res = next(r for r in all_res if r not in allowed)
        edges.append([uid, res, "ACCESSED", "umbrella", 3])
        anomalies.append({"id": uid, "tenant_id": "umbrella", "kind": "access_without_permission", "resource": res})

    with (out / "vertices.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["id", "tenant_id", "type", "name", "attribute"])
        w.writerows(vertices)
    with (out / "edges.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["src", "dst", "relationship", "tenant_id", "weight"])
        w.writerows(edges)
    (out / "injected_anomalies.json").write_text(json.dumps(anomalies, indent=2), encoding="utf-8")
    print(f"{len(vertices)} sommets, {len(edges)} aretes, {len(anomalies)} anomalies injectees -> {out}")


if __name__ == "__main__":
    main()
