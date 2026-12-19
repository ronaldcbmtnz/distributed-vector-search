# Documentación del proyecto

Proyecto final de Sistemas Distribuidos 2026 (MatCom, UH) · Tema **P19 — Motor distribuido de
búsqueda vectorial**.

## Calendario de entregas

| Entrega | Fecha límite | Qué se entrega | Documentos |
|---|---|---|---|
| 1. Implementación con Ray | **1 dic 2026, 23:59 UTC−4** | Prototipo funcional sobre Ray + artefactos de Fase 1 | [`fase1_ray/`](fase1_ray/README.md) |
| 2. Informe de arquitectura | **1 ene 2027, 23:59 UTC−4** | Arquitectura **sin Ray**, en profundidad, componente a componente | [`informe_arquitectura/`](informe_arquitectura/README.md) |
| 3. Examen final | Calendario oficial | Defensa oral del sistema sin Ray, tolerando 2 fallos simultáneos | [`fase3_verificacion/`](fase3_verificacion/README.md) |

Cada entrega se formaliza abriendo un **issue en GitHub** con:

- Tema del proyecto.
- Nombre completo y grupo de cada integrante.
- Enlace a la solución.

## Mapa de documentos

| Documento | Para qué sirve |
|---|---|
| [`00_introduccion.md`](00_introduccion.md) | **Empezar aquí.** El problema, qué lo hace difícil y por qué elegimos cada pieza del diseño. |
| [`interfaces_internas.md`](interfaces_internas.md) | Acuerdos técnicos entre las piezas del repositorio: claves de prueba, arranque, ganchos de fallos, formatos de datos, logs, métricas y estructura de los experimentos. |
| [`fase1_ray/`](fase1_ray/README.md) | Contrato de API, arquitectura con Ray, mapa de dependencias del middleware y experimento inicial. |
| [`informe_arquitectura/`](informe_arquitectura/README.md) | Informe de la arquitectura nativa, según el modelo de la metodología (5 secciones) + registro de decisiones y referencias; unido en [`informe_completo.md`](informe_arquitectura/informe_completo.md) para la entrega. |
| [`fase3_verificacion/`](fase3_verificacion/README.md) | Campaña de fallos y carga, análisis de garantías, comparación Ray/nativo y preparación de la defensa. |
| [`PLAN_FASE2.md`](PLAN_FASE2.md), [`PLAN_FASE3.md`](PLAN_FASE3.md) | Reparto y checklist de la Fase 2 (cerrada) y de la Fase 3. |

## Equipo

| Nombre completo | Grupo |
|---|---|
| Ronald Cabrera Martínez | C411 |
| Josué Javier Senarega | C411 |

> Cada integrante debe poder explicar y defender **toda** la solución, no solo su área.

## Convenciones de estado en los documentos

- ✅ decidido / completo
- ⏳ propuesto, pendiente de confirmar
- 🚧 en redacción
- ⬜ sin empezar
