# Partie 6 - Comparaison des degres GraphFrames / GraphX (sous-graphes par tenant)

| tenant_id | sommets_graphx | degre_non_nul | degres_identiques | differences |
|---|---|---|---|---|
| acme | 162 | 159 | 162 | 0 |
| globex | 134 | 131 | 134 | 0 |
| initech | 106 | 104 | 106 | 0 |
| umbrella | 92 | 90 | 92 | 0 |

Echantillon (sommets les plus connectes) :
| tenant_id | id | vtype | gf_degree | gx_degree | gf_in | gx_in | gf_out | gx_out | pagerank |
|---|---|---|---|---|---|---|---|---|---|
| globex | globex:res:013 | resource | 94 | 94 | 94 | 94 | 0 | 0 | 10.43 |
| acme | acme:r:viewer | role | 62 | 62 | 56 | 56 | 6 | 6 | 6.48 |
| globex | globex:r:viewer | role | 47 | 47 | 42 | 42 | 5 | 5 | 4.55 |
| umbrella | umbrella:res:020 | resource | 42 | 42 | 42 | 42 | 0 | 0 | 6.90 |
| acme | acme:r:analyst | role | 40 | 40 | 30 | 30 | 10 | 10 | 3.72 |
| acme | acme:res:020 | resource | 40 | 40 | 40 | 40 | 0 | 0 | 5.57 |
| acme | acme:r:admin | role | 40 | 40 | 7 | 7 | 33 | 33 | 1.27 |
| initech | initech:r:viewer | role | 38 | 38 | 35 | 35 | 3 | 3 | 5.25 |
| globex | globex:res:027 | resource | 37 | 37 | 37 | 37 | 0 | 0 | 4.48 |
| globex | globex:r:analyst | role | 36 | 36 | 27 | 27 | 9 | 9 | 3.13 |
| acme | acme:r:developer | role | 35 | 35 | 23 | 23 | 12 | 12 | 2.97 |
| globex | globex:r:developer | role | 34 | 34 | 23 | 23 | 11 | 11 | 2.87 |

Remarques :
- GraphFrames `degrees` n'emet aucune ligne pour un sommet isole ; GraphX `degrees` non plus (VertexRDD creux).
  Les deux sont completes a 0 ici, d'ou l'egalite attendue.
- Les aretes inter-tenant sont exclues des deux cotes (filterVertices / subgraph), ce qui garantit l'isolation.

Temps GraphFrames (s) :
| mesure | s |
|---|---|
| gf_motif_user_role_resource | 7.98 |
| gf_degrees_full_graph | 11.14 |
| gf_degrees_per_tenant | 50.88 |

Temps GraphX : voir results/part6_graphx.md
