# Partie 6 - GraphX (Scala)

Graphe complet : 494 sommets, 1914 aretes

## Aretes inter-tenant (triplets) : 2
- acme:r:support -[CAN_ACCESS]-> globex:res:004
- initech:u:0012 -[HAS_ROLE]-> umbrella:r:admin

## Metriques par tenant
| tenant | sommets | aretes | composantes connexes | top pageRank |
|---|---|---|---|---|
| acme | 162 | 639 | 4 | r:viewer (6.48), res:020 (5.57), res:006 (4.55) |
| globex | 134 | 568 | 4 | res:013 (10.43), r:viewer (4.55), res:027 (4.48) |
| initech | 106 | 373 | 3 | res:010 (6.06), res:021 (5.33), r:viewer (5.25) |
| umbrella | 92 | 332 | 3 | res:020 (6.90), r:viewer (3.69), res:022 (3.54) |

## Composantes isolees (taille 1 ou 2) par tenant
- acme : acme:res:015
- acme : acme:res:043
- acme : acme:res:044
- globex : globex:res:023
- globex : globex:res:035
- globex : globex:res:036
- initech : initech:res:027
- initech : initech:res:028
- umbrella : umbrella:res:023
- umbrella : umbrella:res:024

## Top 5 pageRank (tous tenants, calcule par tenant)
- globex:res:013 (resource) pageRank=10.427 degre=94
- umbrella:res:020 (resource) pageRank=6.897 degre=42
- acme:r:viewer (role) pageRank=6.479 degre=62
- initech:res:010 (resource) pageRank=6.060 degre=31
- acme:res:020 (resource) pageRank=5.570 degre=40

NB : une forte centralite signale une position structurelle (role admin, ressource partagee), pas une preuve d'acces frauduleux.

## Temps GraphX
- degrees acme : 3.890 s
- connectedComponents acme : 8.754 s
- pageRank acme : 4.638 s
- degrees globex : 3.248 s
- connectedComponents globex : 7.458 s
- pageRank globex : 3.737 s
- degrees initech : 2.933 s
- connectedComponents initech : 6.106 s
- pageRank initech : 3.651 s
- degrees umbrella : 1.159 s
- connectedComponents umbrella : 4.824 s
- pageRank umbrella : 3.804 s
