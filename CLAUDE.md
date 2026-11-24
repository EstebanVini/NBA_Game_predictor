# CLAUDE.md

Al iniciar cualquier sesión, lee `.Claude/docs/STATUS.md` y `.Claude/docs/DEV_PLAN.md` antes de hacer cualquier cosa, y continúa desde el siguiente paso indicado.

- Especificación del proyecto: `.Claude/docs/PLAN.md` (las reglas de su §3 no se negocian).
- Después de cada tarea: pruebas → actualizar `STATUS.md` → commit `fase-N: <tarea>`.
- Al terminar una fase: revisión con la skill `ponytail:ponytail-review`, criterios de aceptación, `.Claude/docs/phases/fase-N.md`, y esperar confirmación del usuario.
- Spark y pytest corren en Docker (`make ...`), no en el host.

## Directivas de `ponytail` (obligatorias para todo el código)
1. Antes de escribir, entiende el problema: lee la tarea y el código que toca, traza el flujo completo.
2. Escalera, quedarse en el primer peldaño que funcione: ¿hace falta? (YAGNI) → ¿ya existe en el repo? → ¿stdlib? → ¿función nativa de la plataforma? → ¿dependencia ya instalada? → ¿una línea? → solo entonces, el mínimo código que funcione.
3. Bug = causa raíz: revisa todos los llamadores y corrige en la función compartida.
4. Sin abstracciones no pedidas: nada de interfaz con una implementación, factory con un producto, ni config para valores que no cambian.
5. Sin boilerplate ni andamiaje "para después".
6. Borrar antes que agregar. Aburrido antes que ingenioso.
7. Mínimo de archivos; el diff más corto que funcione, pero en el lugar correcto.
8. Pedido complejo: entrega la versión simple y menciona lo que se omitió en la misma respuesta.
9. Entre dos opciones de stdlib del mismo tamaño, la correcta en casos borde.
10. Atajos deliberados con techo conocido llevan comentario `# ponytail: <techo>, <cómo mejorarlo>`.
11. Nunca simplificar: validación de entradas en fronteras de confianza, manejo de errores que evita pérdida de datos, seguridad, accesibilidad, lo pedido explícitamente.
12. Lógica no trivial (ramas, ciclos, parsers, dinero/seguridad) deja UNA prueba ejecutable mínima; las triviales no necesitan prueba.
13. Salida: código primero, luego máximo tres líneas ("omitido: X, agregar cuando Y"). Las explicaciones pedidas (reportes por fase) sí van completas.
