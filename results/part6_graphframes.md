# Partie 6 - GraphFrames

Sommets : 494 - aretes : 1914 - identifiants en collision : 0

## Sommets et aretes par tenant
| tenant_id | user | role | resource | HAS_ROLE | CAN_ACCESS | ACCESSED |
|---|---|---|---|---|---|---|
| acme | 110 | 8 | 44 | 167 | 93 | 380 |
| globex | 90 | 8 | 36 | 124 | 77 | 367 |
| initech | 70 | 8 | 28 | 101 | 55 | 218 |
| umbrella | 60 | 8 | 24 | 97 | 46 | 189 |


## Relations inter-tenant : 2 (non autorisees : 2)

| src | relationship | dst | src_tenant | dst_tenant | authorized |
|---|---|---|---|---|---|
| initech:u:0012 | HAS_ROLE | umbrella:r:admin | initech | umbrella | False |
| acme:r:support | CAN_ACCESS | globex:res:004 | acme | globex | False |


## Motif (u)-[HAS_ROLE]->(r)-[CAN_ACCESS]->(res) : 3582 chaines

| user_tenant | chaines | utilisateurs | ressources |
|---|---|---|---|
| acme | 1597 | 110 | 42 |
| globex | 980 | 90 | 33 |
| initech | 527 | 70 | 43 |
| umbrella | 478 | 60 | 22 |


Exemple :
| user | user_tenant | role | resource | resource_tenant | sensitivity |
|---|---|---|---|---|---|
| acme:u:0001 | acme | acme:r:devops | acme:res:004 | acme | sensitive |
| acme:u:0001 | acme | acme:r:devops | acme:res:008 | acme | sensitive |
| acme:u:0001 | acme | acme:r:devops | acme:res:009 | acme | standard |
| acme:u:0001 | acme | acme:r:devops | acme:res:011 | acme | standard |
| acme:u:0001 | acme | acme:r:devops | acme:res:013 | acme | standard |
| acme:u:0001 | acme | acme:r:devops | acme:res:014 | acme | standard |
| acme:u:0001 | acme | acme:r:devops | acme:res:016 | acme | standard |
| acme:u:0001 | acme | acme:r:devops | acme:res:019 | acme | standard |


## Utilisateurs cumulant le plus de roles
| id | n_roles | tenant_id |
|---|---|---|
| acme:u:0007 | 6 | acme |
| acme:u:0002 | 3 | acme |
| acme:u:0046 | 3 | acme |
| umbrella:u:0039 | 3 | umbrella |
| globex:u:0047 | 3 | globex |
| umbrella:u:0052 | 3 | umbrella |
| acme:u:0095 | 3 | acme |
| acme:u:0093 | 3 | acme |


## Ressources les plus accessibles (in-degree ACCESSED)
| id | distinct_accessors | tenant_id |
|---|---|---|
| globex:res:013 | 74 | globex |
| umbrella:res:020 | 37 | umbrella |
| acme:res:020 | 35 | acme |
| globex:res:027 | 34 | globex |
| acme:res:006 | 29 | acme |
| globex:res:010 | 27 | globex |
| acme:res:040 | 27 | acme |
| acme:res:024 | 26 | acme |


## Cas inhabituels (18)
Seuils : roles >= 4 ; reach > 0.6 ; acces > moyenne + 3.0 sigma ; toute arete inter-tenant non autorisee ; tout acces sans chaine d'autorisation.

| tenant_id | entity_id | rule | value | threshold | reason |
|---|---|---|---|---|---|
| acme | acme:r:support | cross_tenant | 1.00 | 0.00 | CAN_ACCESS vers globex:res:004 (tenant globex) |
| acme | acme:u:0007 | many_roles | 6.00 | 4.00 | utilisateur avec 6 roles (>= seuil) |
| acme | acme:res:006 | wide_permission | 0.66 | 0.60 | ressource autorisee a 72 utilisateurs sur 110 |
| acme | acme:res:016 | wide_permission | 0.65 | 0.60 | ressource autorisee a 71 utilisateurs sur 110 |
| acme | acme:res:020 | wide_permission | 0.86 | 0.60 | ressource autorisee a 95 utilisateurs sur 110 |
| acme | acme:res:032 | wide_permission | 0.66 | 0.60 | ressource autorisee a 72 utilisateurs sur 110 |
| acme | acme:res:040 | wide_permission | 0.66 | 0.60 | ressource autorisee a 72 utilisateurs sur 110 |
| globex | globex:res:013 | access_concentration | 74.00 | 56.37 | accedee par 74 utilisateurs (moyenne + 3 sigma du tenant) |
| globex | globex:res:003 | wide_permission | 0.63 | 0.60 | ressource autorisee a 57 utilisateurs sur 90 |
| globex | globex:res:010 | wide_permission | 0.73 | 0.60 | ressource autorisee a 66 utilisateurs sur 90 |
| globex | globex:res:013 | wide_permission | 0.94 | 0.60 | ressource autorisee a 85 utilisateurs sur 90 |
| globex | globex:res:027 | wide_permission | 0.73 | 0.60 | ressource autorisee a 66 utilisateurs sur 90 |
| initech | initech:u:0012 | cross_tenant | 1.00 | 0.00 | HAS_ROLE vers umbrella:r:admin (tenant umbrella) |
| initech | initech:res:010 | wide_permission | 0.71 | 0.60 | ressource autorisee a 50 utilisateurs sur 70 |
| umbrella | umbrella:u:0021 | access_without_permission | 1.00 | 0.00 | acces a umbrella:res:001 sans role l'autorisant |
| umbrella | umbrella:u:0033 | access_without_permission | 1.00 | 0.00 | acces a umbrella:res:005 sans role l'autorisant |
| umbrella | umbrella:res:013 | wide_permission | 0.62 | 0.60 | ressource autorisee a 37 utilisateurs sur 60 |
| umbrella | umbrella:res:020 | wide_permission | 0.95 | 0.60 | ressource autorisee a 57 utilisateurs sur 60 |


## Evaluation des regles
Anomalies injectees detectees : 6/6 (rappel 100%). Alertes hors verite terrain : 12 (a analyser : ce ne sont pas forcement des fraudes, ex. role admin legitimement large).

- ('acme:res:006', 'wide_permission')
- ('acme:res:016', 'wide_permission')
- ('acme:res:020', 'wide_permission')
- ('acme:res:032', 'wide_permission')
- ('acme:res:040', 'wide_permission')
- ('globex:res:003', 'wide_permission')
- ('globex:res:010', 'wide_permission')
- ('globex:res:013', 'wide_permission')
- ('globex:res:027', 'wide_permission')
- ('initech:res:010', 'wide_permission')
- ('umbrella:res:013', 'wide_permission')
- ('umbrella:res:020', 'wide_permission')


## Temps GraphFrames (s)
{'gf_motif_user_role_resource': 7.981, 'gf_degrees_full_graph': 11.138, 'gf_degrees_per_tenant': 50.878}
