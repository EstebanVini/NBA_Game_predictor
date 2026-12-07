# Presentación — guion de 15 minutos

| Min | Bloque | Diapositiva | Qué decir | Qué mostrar |
|---|---|---|---|---|
| 0–2 | Problema | 1. Título · 2. El problema | "Una casa de apuestas fija sus momios con probabilidades de referencia (Elo). Los apostadores informados le ganan donde esa referencia se equivoca. Pregunta: **¿podemos calcular nuestras propias probabilidades, mejores, con datos públicos, y cuánto dejaría de perder el casino?**" | Ejemplo de momio: 70 % → 1.36 decimal |
| 2–4 | Datos | 3. Fuentes y volumen | "Tres fuentes públicas: tracking SportVU con la posición de cada jugador 25 veces por segundo (64 GB), play-by-play de 1996 a 2025 (4 GB) y Kaggle para validar. **77 GB** en total. Limitaciones: tracking de una sola temporada; sin lesiones." | Gráfica 1 (volumen por fuente) |
| 4–8 | Solución | 4. Arquitectura · 5. ETL · 6. Demo del notebook | "Spark en Dataproc con un clúster efímero que se borra solo, y Delta Lake en Cloud Storage. Medallion: bronze (crudo tipado), silver (partidos validados: 99.7 % válidos, cuadran con la NBA oficial al décimo de punto), gold (variables solo con partidos anteriores, sin fuga). Por qué no local: se acabó el disco." | Diagrama de `documento.md`; en el notebook, la celda del partido de muestra de bronze a gold |
| 8–12 | Resultados | 7. Estilos · 8. Evolución · 9. Modelo vs. Elo · 10. Casino | "4 estilos ofensivos y 4 defensivos con KMeans sobre el tracking; un clasificador los extiende a 30 años con 85-90 % de acierto. El modelo acierta 64.6 % y está **mejor calibrado que Elo** (1.3 % vs. 4.4 % de error). Hallazgo honesto: los estilos no mejoran la predicción, pero explican el partido. **Casino: con Elo pierde 682 unidades en 3 temporadas; con el modelo gana 138.**" | Gráficas 2-5 + página web en vivo (elegir dos equipos, mostrar probabilidad, momio justo y factores) |
| 12–14 | Valor | 11. Costo vs. beneficio · 12. Riesgos y gobierno | "Costo: [X] USD de nube (≤ 5). Beneficio: 820 unidades en la simulación. Riesgos: lesiones, envejecimiento del modelo, términos de uso de los datos. Gobierno: linaje por archivo, registro de calidad, diccionario de datos, sin datos personales." | Tabla de costo; tabla de riesgos |
| 14–15 | Cierre | 13. Recomendación | "Recomendamos usar el modelo para las líneas de apertura, con revisión del trader por lesiones, empezando con un piloto de una temporada. Siguientes pasos: extracción diaria, lesiones, boosting." | — |

## Demo en vivo (minuto ~11, 60 segundos)
1. Abrir `http://localhost:8000`.
2. Elegir dos equipos (p. ej. BOS local vs. un rival débil) → **Predecir**: probabilidad, momio justo y estilos.
3. Cambiar a **cancha neutral** → la probabilidad del local baja (efecto de la localía).
4. Leer los 3 factores principales.

**Plan B si falla la red o la laptop:** capturas de pantalla de la página y del notebook ya ejecutado.

## Evidencia a capturar antes de presentar
- Consola de Dataproc → Jobs: la lista de jobs en estado `DONE`.
- Salidas `QUALITY`, `STYLES`, `GOLD`/`MODEL`/`CASE` (terminal).
- Cloud Storage: el bucket con `raw/`, `lakehouse/`, `models/`.
- Facturación de GCP: costo del proyecto.
- Notebook ejecutado con las gráficas y la página web con una predicción.
