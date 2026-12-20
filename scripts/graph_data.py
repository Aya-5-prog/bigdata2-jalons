"""Generation d'un graphe multi-tenant utilisateurs - roles - ressources (Python pur, reproductible).

Sommets : id (stable, prefixe par le tenant : "T1:U-007"), tenant_id, type (USER|ROLE|RESOURCE), name.
Aretes  : src, dst, relationship (HAS_ROLE | CAN_ACCESS | ACCESSED), tenant_id (tenant de src).

Anomalies injectees volontairement (pour valider les regles de detection de la Partie 6) :
  - T1:U-007 cumule les 6 roles du tenant                          -> regle ROLES_CUMULES
  - T2:RES-003 est consultee par ~85 % des utilisateurs de T2        -> regle RESSOURCE_TRES_ACCESSIBLE
  - 2 aretes ACCESSED de T3 vers des ressources de T1                -> regle LIEN_INTER_TENANT
"""
import random

TENANTS = {"T1": 40, "T2": 35, "T3": 30}          # tenant -> nombre d'utilisateurs
ROLES = ["ADMIN", "EDITOR", "VIEWER", "BILLING", "SUPPORT", "AUDITOR"]
N_RESOURCES = 25
RES_KINDS = ["dashboard", "report", "api_key", "invoice", "ticket"]


def generate(seed=42):
    rnd = random.Random(seed)
    vertices, edges = [], set()
    users_by_t, roles_by_t, res_by_t, allowed = {}, {}, {}, {}

    for t, n_users in TENANTS.items():
        users = [f"{t}:U-{i:03d}" for i in range(1, n_users + 1)]
        roles = {r: f"{t}:ROLE-{r}" for r in ROLES}
        res = [f"{t}:RES-{i:03d}" for i in range(1, N_RESOURCES + 1)]
        users_by_t[t], roles_by_t[t], res_by_t[t] = users, roles, res

        vertices += [(u, t, "USER", f"user_{u.split(':')[1]}") for u in users]
        vertices += [(rid, t, "ROLE", r) for r, rid in roles.items()]
        vertices += [(x, t, "RESOURCE", f"{RES_KINDS[i % len(RES_KINDS)]}_{i + 1:03d}")
                     for i, x in enumerate(res)]

        # CAN_ACCESS : role -> ressources
        share = {"ADMIN": 1.0, "EDITOR": 0.6, "VIEWER": 0.4, "BILLING": 0.2, "SUPPORT": 0.3, "AUDITOR": 0.4}
        allowed[t] = {}
        for r, rid in roles.items():
            chosen = [x for x in res if rnd.random() < share[r]]
            allowed[t][rid] = set(chosen)
            for x in chosen:
                edges.add((rid, x, "CAN_ACCESS", t))

        # HAS_ROLE : 1 ou 2 roles par utilisateur ; ADMIN reserve a 2 utilisateurs
        low = [r for r in ROLES if r != "ADMIN"]
        for i, u in enumerate(users):
            mine = {"ADMIN"} if i < 2 else set()
            if not mine:
                mine = set(rnd.sample(low, 1 if rnd.random() < 0.7 else 2))
            for r in mine:
                edges.add((u, roles[r], "HAS_ROLE", t))

    # ACCESSED : chaque utilisateur consulte 3 a 5 ressources autorisees par ses roles
    has_role = {}
    for (s, d, rel, t) in edges:
        if rel == "HAS_ROLE":
            has_role.setdefault(s, set()).add(d)
    for t in TENANTS:
        for u in users_by_t[t]:
            ok = set().union(*[allowed[t][r] for r in has_role[u]])
            for x in rnd.sample(sorted(ok), min(len(ok), rnd.randint(3, 5))):
                edges.add((u, x, "ACCESSED", t))

    # --- anomalies injectees ---
    for r in ROLES:                                           # T1:U-007 cumule tous les roles
        edges.add(("T1:U-007", roles_by_t["T1"][r], "HAS_ROLE", "T1"))
    hot = "T2:RES-003"                                        # ressource "chaude" de T2
    for r_id in roles_by_t["T2"].values():                    # accessible par tous les roles : acces legitimes
        edges.add((r_id, hot, "CAN_ACCESS", "T2"))
    for u in users_by_t["T2"]:
        if rnd.random() < 0.85:
            edges.add((u, hot, "ACCESSED", "T2"))
    edges.add(("T3:U-004", "T1:RES-001", "ACCESSED", "T3"))   # liens inter-tenant interdits
    edges.add(("T3:U-011", "T1:RES-005", "ACCESSED", "T3"))

    return sorted(vertices), sorted(edges)


if __name__ == "__main__":
    v, e = generate()
    print(len(v), "sommets,", len(e), "aretes")
