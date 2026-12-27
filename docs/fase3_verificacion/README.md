# Fase 3 — Verificación, comparación y defensa

> **Peso:** 35 %:
> - Campaña de fallos/carga: 10 %
> - Análisis de garantías: 5 %
> - Comparación Ray/nativo: 5 %
> - Defensa individual: 10 %
> - Reproducibilidad, informe y disclosure: 5 %
>
> **La pregunta cambia** de *"¿funciona el caso normal?"* a *"¿qué garantiza el sistema bajo los
> fallos y cargas relevantes, y qué evidencia respalda esa afirmación?"*. Esta fase **no** es
> para añadir features.

> Tareas, reparto y orden: [`../PLAN_FASE3.md`](../PLAN_FASE3.md).

| Documento | Contenido | Estado |
|---|---|---|
| [`01_campana_fallos_carga.md`](01_campana_fallos_carga.md) | Campaña mínima común + específica, con registro experimental | ⬜ |
| [`02_analisis_garantias.md`](02_analisis_garantias.md) | Qué se garantiza, bajo qué condiciones y con qué evidencia | Safety ✅; liveness y rendimiento ⬜ |
| [`03_comparacion_ray_nativo.md`](03_comparacion_ray_nativo.md) | Comparación en las dimensiones de la metodología | Código, dependencias y garantías ✅; medidas y fallos ⬜ |
| [`04_preparacion_defensa.md`](04_preparacion_defensa.md) | Guía de estudio y ensayo para la defensa individual | ⬜ |
| [`05_predicciones_linea_r.md`](05_predicciones_linea_r.md) | Predicciones de la línea R, escritas antes de la campaña | ✅ |

## Checklist

- [ ] Cada experimento tiene los 10 campos del registro y evidencia legible por máquina.
- [ ] Los IDs de escenario siguen el vocabulario del curso (F0–F21) cuando aplican.
- [ ] Los escenarios no aplicables están justificados (no se inventan componentes para poder
  ejecutarlos).
- [ ] Todo se reproduce desde cero con `make exp-native SCENARIO=<ID>` (`make exp` es el de la Fase 1).
- [ ] `ai_use.yaml` está actualizado.
