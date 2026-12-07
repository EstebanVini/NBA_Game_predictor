# Estilos de juego (Fase 3)

**Cómo se obtuvieron:** KMeans (MLlib) sobre los equipo-partidos de 2015-16 con tracking SportVU (1,262 filas = 631 partidos), métricas estandarizadas. k entre 4 y 8 elegido por silhouette → **k = 4** en ofensiva y en defensa. Solo métricas de *cómo* juega un equipo (proporciones de tiro, ritmo, rebote, asistencias, velocidad, distancia del defensor), nunca de eficiencia ni del resultado.

Después, una regresión logística multinomial predice el estilo **solo con play-by-play** (sin tracking) para extenderlo a 1996-2025:

| Lado | Silhouette (k = 4…8) | Accuracy CV 5 pliegues (solo PBP) |
|---|---|---|
| Ofensiva | 0.165 · 0.160 · 0.157 · 0.153 · 0.139 | **85.1 %** |
| Defensa | 0.196 · 0.171 · 0.178 · 0.180 · 0.176 | **90.0 %** |

**Limitación:** silhouette bajo (≈ 0.2): los estilos son tendencias continuas, no grupos aislados. Por eso el modelo usa la **probabilidad** de cada estilo (promedio móvil de los últimos partidos), no una etiqueta única. Los estilos se definen con una sola temporada (2015-16): en épocas lejanas (1996-2005) los equipos caen sobre todo en "media distancia clásica", lo que es real (la liga casi no tiraba triples) pero describe épocas más que equipos.

## Estilos ofensivos
| # | Nombre | Métricas dominantes (centroide) | Equipo-partidos 2015-16 | Ejemplos 2015-16 |
|---|---|---|---|---|
| 0 | Ritmo alto sin media distancia | media distancia ↓, ritmo ↑ | 271 | ATL, HOU, PHI |
| 1 | Perimetral (triples) | tiros en el aro ↓, triples ↑ | 293 | DAL, CLE, LAC |
| 2 | Media distancia clásica | media distancia ↑, triples ↓ | 344 | SAS, MIN, ORL |
| 3 | Físico: rebote ofensivo y tiros contestados | rebote ofensivo ↑, distancia del defensor al tirar ↓ | 348 | MIL, OKC, DET |

## Estilos defensivos
| # | Nombre | Métricas dominantes (centroide) | Equipo-partidos 2015-16 | Ejemplos 2015-16 |
|---|---|---|---|---|
| 0 | Presión individual | asistencias del rival ↓, distancia al tirador rival ↓ | 276 | BOS, NYK, IND |
| 1 | Protege el aro, concede media distancia | media distancia rival ↑, tiros rivales en el aro ↓ | 375 | SAS, CHA, CLE |
| 2 | Cierra la pintura, concede triples | triples rivales ↑, triples de esquina ↑ | 295 | SAC, MEM, HOU |
| 3 | Cierra el perímetro, concede el aro | tiros rivales en el aro ↑, media distancia rival ↓ | 310 | MIL, LAL, BKN |

Los nombres viven en `conf/settings.yaml` (`style_names`) y llegan a la API vía `models/v1/model.json`. Tabla completa con centroides: `silver/style_catalog`.
