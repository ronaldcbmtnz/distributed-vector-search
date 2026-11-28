# Experimento inicial (Fase 1)

> ⬜ **Esqueleto.** Peso: 3 %. **Qué pide la metodología:** al menos un fallo, concurrencia o
> workload controlado que revele el comportamiento del runtime **antes** de retirarlo.
> Evidencia preferente: logs, métricas o CSV legibles por máquina. Las capturas son solo apoyo.

## Ejecuciones y evidencia (ya ejecutadas; falta redactar los registros)

Todas en el Compose de 4 nodos Ray (head + 3 workers), S = 4, RF = 3, W = 2, 5000 vectores
d = 128, semilla 20261125, 8 clientes, plazo 300 ms. Un clúster nuevo por ejecución. Reproducir:
`experiments/campaign_f1.sh [run_id ...]`. Cada carpeta de `experiments/results/f1/<run_id>/`
trae `report.md` (con la tabla antes/durante/después del fallo), `run.json`,
`fault_windows.json`, `faults.jsonl`, `client/timeline.csv`, latencias, historias y logs.

| Experimento | `run_id` | Fallo |
|---|---|---|
| E2 (línea base) | `f1-e2-base` | — |
| E2 | `f1-e2-raydelay` | Una réplica de s1 con 500 ms (el hedge lo oculta) |
| E2 | `f1-e2-slow-shard` | Las 3 réplicas de s1 con 500 ms (vence el plazo → parcial) |
| E2 | `f1-e2-netem` | 200 ms de red en un worker |
| E2 | `f1-e2-shard-down` | Las 3 réplicas de s0 muertas sin reinicio |
| E3 | `f1-e3` | — |
| E1 | `f1-e1-norestart` | `kill -9` del primario de s0, `max_restarts = 0` |
| E1 | `f1-e1-restart` | Ídem con `max_restarts = 3` |
| E1 (E4 del plan) | `f1-e1-two-workers` | `docker kill` de dos workers a la vez |

## Plantilla de registro (los 10 campos de la metodología)

| Campo | Contenido |
|---|---|
| Escenario | |
| Workload | |
| Afirmación bajo prueba | |
| Predicción | |
| Configuración | (S, RF, nodos Ray, `max_restarts`, plazos, nº de vectores, d, semilla) |
| Trigger del fallo | (qué, cuándo, cómo) |
| Evidencia recogida | (ficheros en `experiments/results/...`) |
| Resultado observado | |
| Conclusión | |
| Incertidumbre restante | |

---

## E1 — Crash de un actor de shard durante una carga mixta

- **Afirmación bajo prueba:** "Ray recupera el actor, pero no su estado".
- **Predicción:**
  - Con `max_restarts = 0`, las búsquedas reciben `RayActorError` para ese shard y el sistema
    responde parcial marcado.
  - Con `max_restarts > 0`, el actor vuelve con el **índice vacío** y las búsquedas posteriores
    devuelven resultados sin los vectores de ese shard **sin marcarlo como parcial**. Es el
    hallazgo clave para el rediseño: hace falta persistencia y un estado "lista".
- **Trigger:** `kill -9` del proceso worker que aloja el actor, y `ray.kill(actor)`.
- _(registro pendiente)_

## E2 — Shard lento y política de parciales

- **Afirmación bajo prueba:** "Con plazo global, una búsqueda nunca espera más de `deadline_ms`
  + margen, y marca el shard faltante".
- **Predicción:** p99 ≈ `deadline_ms`; fracción de parciales ≈ fracción de consultas afectadas;
  recall@k ≈ cobertura.
- **Trigger:** retraso artificial configurable en un actor de shard.
- _(registro pendiente)_

## E3 — Escrituras y búsquedas concurrentes sobre los mismos ids

- **Afirmación bajo prueba:** "El buzón del actor serializa las operaciones: una búsqueda nunca
  ve vector y metadatos de versiones distintas".
- **Predicción:** 0 mezclas detectadas por el checker. Latencia de búsqueda creciente con la
  tasa de escrituras en ese shard.
- _(registro pendiente)_

## Conclusiones para el rediseño

_(completar: qué semántica de fallo **observamos** en lugar de asumir, y cómo cambia el mapa de
dependencias)_
