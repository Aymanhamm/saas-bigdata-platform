# Partie 3 - Resultats Spark SQL / DataFrames

## CA par ville (DataFrame = SQL)
| Ville | CA (MAD) | Livrees | Panier moyen |
|---|---|---|---|
| Casablanca | 521 889.82 | 4296 | 121.48 |
| Rabat | 399 610.11 | 3287 | 121.57 |
| Marrakech | 324 463.30 | 2631 | 123.32 |
| Tanger | 253 272.61 | 2077 | 121.94 |
| Agadir | 207 142.37 | 1704 | 121.56 |
| Fes | 144 161.08 | 1168 | 123.43 |

## CA par categorie et ville
| city | category | ca_mad | nb |
|---|---|---|---|
| Agadir | libanais | 34 005.22 | 278 |
| Agadir | healthy | 31 843.83 | 251 |
| Agadir | patisserie | 31 428.25 | 268 |
| Agadir | tacos | 27 319.52 | 228 |
| Agadir | marocain | 23 212.83 | 205 |
| Agadir | burger | 18 230.04 | 148 |
| Agadir | pizza | 11 111.08 | 86 |
| Agadir | sushi | 10 822.49 | 83 |
| Agadir | asiatique | 10 258.51 | 81 |
| Agadir | italien | 8 910.60 | 76 |
| Casablanca | sushi | 81 797.50 | 666 |
| Casablanca | italien | 72 697.47 | 614 |
| Casablanca | pizza | 71 171.47 | 575 |
| Casablanca | asiatique | 67 485.24 | 530 |
| Casablanca | tacos | 51 179.17 | 450 |
| Casablanca | healthy | 50 743.97 | 419 |
| Casablanca | marocain | 35 114.87 | 295 |
| Casablanca | patisserie | 33 539.45 | 287 |
| Casablanca | libanais | 30 198.53 | 237 |
| Casablanca | burger | 27 962.15 | 223 |
| Fes | burger | 33 811.57 | 279 |
| Fes | italien | 29 242.47 | 246 |
| Fes | marocain | 22 884.30 | 176 |
| Fes | libanais | 18 834.17 | 152 |
| Fes | asiatique | 18 335.15 | 150 |
| Fes | pizza | 10 938.83 | 82 |
| Fes | healthy | 10 114.59 | 83 |
| Marrakech | patisserie | 56 849.25 | 461 |
| Marrakech | healthy | 55 875.95 | 454 |
| Marrakech | tacos | 49 240.85 | 397 |
| Marrakech | burger | 38 692.19 | 301 |
| Marrakech | asiatique | 37 573.11 | 312 |
| Marrakech | pizza | 27 356.61 | 228 |
| Marrakech | libanais | 19 694.53 | 162 |
| Marrakech | sushi | 19 603.36 | 158 |
| Marrakech | italien | 19 577.45 | 158 |
| Rabat | patisserie | 82 608.17 | 692 |
| Rabat | healthy | 50 185.89 | 405 |
| Rabat | libanais | 45 939.42 | 378 |
| Rabat | burger | 43 953.55 | 359 |
| Rabat | tacos | 41 287.25 | 333 |
| Rabat | italien | 39 539.11 | 326 |
| Rabat | asiatique | 39 238.26 | 320 |
| Rabat | sushi | 29 576.89 | 252 |
| Rabat | pizza | 27 281.57 | 222 |
| Tanger | healthy | 62 748.55 | 521 |
| Tanger | patisserie | 33 008.48 | 286 |
| Tanger | italien | 28 794.34 | 228 |
| Tanger | burger | 28 603.94 | 236 |
| Tanger | asiatique | 26 521.10 | 219 |
| Tanger | sushi | 20 257.27 | 164 |
| Tanger | tacos | 19 565.96 | 162 |
| Tanger | pizza | 11 668.32 | 93 |
| Tanger | libanais | 11 237.61 | 90 |
| Tanger | marocain | 10 867.04 | 78 |

## Repartition distance_band
| distance_band | count |
|---|---|
| court | 12084 |
| long | 13463 |
| moyen | 24453 |

## Temps mesures (s)
| Mesure | Temps (s) |
|---|---|
| CA par ville (RDD, reduceByKey) | 0.94 |
| CA par ville (DataFrame) | 0.60 |
| CA par ville (SQL) | 0.51 |
| CA categorie x ville (BroadcastHashJoin) | 0.38 |
| CA categorie x ville (SortMergeJoin) | 0.27 |
| distance_band UDF Python (150k lignes) | 9.77 |
| distance_band when/otherwise (150k lignes) | 6.16 |
| Pipeline RDD complet (Partie 2) | 90.22 |

