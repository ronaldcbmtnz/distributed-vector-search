# Experimento inicial (Fase 1)

> ✅ **Ejecutado y registrado.** Peso: 3 %. **Qué pide la metodología:** al menos un
> fallo, concurrencia o workload controlado que revele el comportamiento del runtime **antes** de
> retirarlo. Evidencia preferente: logs, métricas o CSV legibles por máquina.

Se hicieron tres experimentos (E1 crash, E2 lentitud y shard caído, E3 concurrencia) en nueve
ejecuciones. Todos usan la misma configuración base y un clúster nuevo por ejecución, así que
ningún fallo arrastra efectos a la siguiente.

## Configuración común

| Parámetro | Valor |
|---|---|
| Despliegue | Docker Compose: head Ray (sin CPU, aloja el `Catalog`) + 3 workers Ray + gateway HTTP (driver por Ray Client) |
| Versiones | Ray 2.60.1, Python 3.12. Imagen `Dockerfile.offline` (python:3.12-slim + paquetes del `.venv` de desarrollo; gRPC 1.85.4) |
| Datos | S = 4 shards, RF = 3, W = 2 (cuenta al primario); placement `STRICT_SPREAD`: cada shard tiene una réplica en cada worker |
| Dataset | 5000 vectores, d = 128, 32 clusters, métrica L2, semilla 20261125; ground truth exacto por fuerza bruta |
| Carga | 8 clientes del SDK (`max_retries = 0`), k = 10, consistencia `eventual`, plazo de búsqueda 300 ms, intento 120 ms, escritura 2 s |
| Máquina | Una sola máquina (16 CPU, 14 GiB). Los contenedores **simulan** dominios de fallo: comparten kernel, CPU y disco |
| Código | Commit `3fa150a` con los cambios que luego se commitearon como `3d1578c` (`run.json` lo marca `-dirty`); `f1-e2-slow-shard` en `3d1578c` |

**Reproducir:** `experiments/campaign_f1.sh [run_id ...]`.

**Evidencia:** cada `experiments/results/f1/<run_id>/` trae:
- `report.md`: resumen, con la tabla antes/durante/después del fallo.
- `run.json`: parámetros, commit y resultados.
- `fault_windows.json` y `faults.jsonl`: ventanas y eventos del fallo, con reloj monotónico.
- `client/timeline.csv`: serie por segundo.
- `client/latencies.csv.gz`: una fila por operación.
- `client/histories.tar.gz`: historias del SDK.
- `logs.tar.gz`: logs JSON del gateway, el `Catalog` y las 12 réplicas.
- `status_before.json` y `status_after.json`: estado de cada réplica.

| Experimento | `run_id` | Fallo |
|---|---|---|
| E2 (línea base) | `f1-e2-base` | — |
| E2a | `f1-e2-raydelay` | Una réplica de s1 con 500 ms |
| E2b | `f1-e2-slow-shard` | Las 3 réplicas de s1 con 500 ms |
| E2c | `f1-e2-netem` | 200 ms de red en un worker (`tc netem`) |
| E2d | `f1-e2-shard-down` | Las 3 réplicas de s0 muertas sin reinicio (`ray.kill`) |
| E3 | `f1-e3` | — |
| E1a | `f1-e1-norestart` | `kill -9` del primario de s0, `max_restarts = 0` |
| E1b | `f1-e1-restart` | Ídem con `max_restarts = 3` |
| E1c | `f1-e1-two-workers` | `docker kill` de dos workers a la vez |

**Cómo leer las ventanas.** "Antes / durante / después" se asignan por el instante de
invocación de cada operación respecto a los eventos `fault_applied` y `fault_recovered`. El
evento se escribe cuando el comando de inyección **termina**, así que alguna operación lanzada
justo antes ya puede verse afectada (aparece como error o parcial en "antes").

---

## E1 — Crash de una réplica y de nodos completos durante una carga mixta

| Campo | Contenido |
|---|---|
| Escenario | F1 (crash de un proceso) y F2 (crash con reinicio) del vocabulario del curso, sobre el **primario** de un shard. Variante E1c: crash simultáneo de dos nodos (dos workers). |
| Workload | Mixto: 4 clientes buscan (2000 consultas del dataset) y 4 escriben upserts nuevos (2000; 3000 + 3000 en E1c). |
| Afirmación bajo prueba | "Ray recupera el **proceso** del actor, pero no su **estado**". Además: el diseño nunca sirve datos incompletos en silencio, y una escritura confirmada sobrevive a la caída del primario porque W = 2 incluye un backup. |
| Predicción | **E1a** (`max_restarts = 0`): Ray da `ActorDiedError`; las búsquedas pasan a otra réplica (cobertura completa); las escrituras del shard fallan con `unavailable`, porque F1 no tiene failover. **E1b** (`max_restarts = 3`): el actor vuelve en menos de un segundo con el índice **vacío**; sin la marca "no lista" las búsquedas perderían ese shard **sin marcarlo**, pero nuestra réplica reconstruida se declara no lista y no sirve. **E1c**: con un solo superviviente por shard, las búsquedas siguen y las escrituras pierden el quórum. |
| Configuración | Común. `max_restarts` = 0 (E1a, E1c) o 3 (E1b, vía `DVS_ACTORS_MAX_RESTARTS`). |
| Trigger del fallo | E1a/E1b: `kill -9` del PID de `s0/r0` (primario) dentro de su contenedor, unos 2 s después de empezar la carga (`--fault-kind kill-pid`). E1c: `docker kill` de `ray-worker-1` y, 1 s después, de `ray-worker-3`. Se ordena levantarlos a los 10–12 s; el clúster vuelve a tener 4 nodos sanos unos 35 s después del primer kill. |
| Evidencia recogida | `experiments/results/f1/f1-e1-{norestart,restart,two-workers}/`: ventanas, `status_after.json`, logs `replica.started` y `replica.not_ready`, `faults.jsonl`. |
| Resultado observado | Ver la tabla y los hechos de abajo. |
| Conclusión | Confirmada. Ray da **disponibilidad del proceso, no de los datos**: el actor reconstruido vuelve vacío y, además, sin su rol (no sabe que era el primario). Lo que mantuvo la funcionalidad fueron mecanismos **nuestros**: réplicas con todo lo confirmado, enrutamiento a otra réplica y la marca "no lista". Sin failover del primario, un shard sin primario deja de aceptar escrituras **para siempre**, incluso cuando vuelven los nodos. Con RF = 3, dos nodos caídos dejan todos los shards sin quórum. |
| Incertidumbre restante | Solo se mató el primario de un shard: el crash de un backup se cubre en los tests de integración, no aquí. Se midió con 5000 vectores, no con 100 000. No se comprobó qué hace Ray con el placement group `STRICT_SPREAD` cuando vuelven los nodos: las réplicas muertas no se recrearon, porque `max_restarts = 0`. |

| Ejecución | Ventana | Búsquedas | Escrituras | Errores | Parciales | p99 (ms) |
|---|---|---:|---:|---:|---:|---:|
| E1a | antes | 602 | 773 | 0 | 0 | 88 |
| E1a | durante | 714 | 937 | 242 (`503`) | 0 | 58 |
| E1a | después | 684 | 290 | 69 (`503`) | 0 | 52 |
| E1b | antes | 585 | 763 | 1 (`503`) | 0 | 88 |
| E1b | durante | 667 | 607 | 146 (`503`) | 0 | 71 |
| E1b | después | 748 | 630 | 160 (`503`) | 0 | 73 |
| E1c | antes | 238 | 300 | 4 | 0 | 145 |
| E1c | durante | 2762 | 121 | 121 | 0 | 2009 |
| E1c | después | 0 | 2579 | 2579 | 0 | 2020 |

Hechos concretos:

- **E1a y E1b:**
  - Las **2000 búsquedas** dieron cobertura completa y recall@10 = 1,000.
  - Fallaron 311 (E1a) y 307 (E1b) de 2000 escrituras, todas con `503 unavailable`. Son, más o
    menos, la cuarta parte de las escrituras posteriores al crash: las que caen en s0.
- **E1b, el reinicio:**
  - Ray reconstruyó `s0/r0` **0,2 s** después del `kill -9`, con un PID nuevo (251 → 252).
  - El log muestra `replica.started` con `reconstructed: true` y después `replica.not_ready`.
  - `status_after` la muestra con `applied_seq = 0`, `ready = false` y rol `backup`: el
    constructor no conoce el rol que le asignó el `Catalog`.
- **Los backups conservan lo confirmado:** `s0/r1` y `s0/r2` terminaron con
  `applied_seq = commit_seq` (1430 en E1a, 1450 en E1b). No se perdió ninguna escritura
  confirmada, pero tampoco se pudo escribir más en s0.
- **E1c:**
  - Sobrevivió una réplica por shard, la de `ray-worker-2`; `s2/r0` era primario.
  - Las **3000 búsquedas** fueron bien (recall 1,000, 248 hedges).
  - Escrituras: 2040 `503` (primario muerto) y 664 `504 deadline_exceeded` (s2: primario vivo,
    sin backup que confirme a tiempo).
  - Cada `504` hace esperar 2 s al escritor: por eso la ejecución duró 374 s y el p99 es de unos
    2000 ms.
  - Los workers volvieron al clúster (4 nodos vivos), pero las réplicas no: las escrituras no se
    recuperaron.

**Antes de las correcciones** (primera ronda, no archivada) este experimento destapó dos fallos
del diseño sobre Ray:

- En E1b, el gateway resolvía el handle con `ray.get_actor` dentro del bucle de eventos.
  Mientras el actor se reiniciaba, eso congeló el gateway **más de 1 s**, y 3 búsquedas salieron
  como parciales con cobertura **0** (marcadas, pero inútiles).
- En E1c, el `Catalog` estaba en un worker caído y el gateway respondía 500 a todo, incluido
  `/health`.

Ambos están corregidos y las ejecuciones de arriba son posteriores.

## E2 — Shard lento, red lenta, shard caído y política de parciales

| Campo | Contenido |
|---|---|
| Escenario | F3 (nodo lento) y "shard no disponible y política de resultados parciales", el escenario específico de búsqueda vectorial que pide la metodología. |
| Workload | Solo búsquedas: 2000 consultas del dataset repartidas entre 8 clientes, k = 10, `allow_partial = true`. |
| Afirmación bajo prueba | "Con plazo global, una búsqueda nunca espera más de `deadline_ms` + margen y marca el shard que falta". Y: "una réplica lenta no degrada la respuesta si hay otra réplica" (hedge). |
| Predicción | **E2a** (una réplica lenta): el hedge a los 120 ms la esquiva; 0 parciales; sube algo el p99. **E2b** (shard entero lento, 500 ms > 300 ms): parciales con cobertura 0,75 y latencia ≈ `deadline_ms`; recall ≈ cobertura en esas búsquedas. **E2c** (`netem` 200 ms en un worker): como E2a; ese worker aloja una réplica de cada shard (un tercio de las réplicas). **E2d** (shard caído): parciales con cobertura 0,75 sin esperar al plazo. |
| Configuración | Común. Retraso inyectado dentro del actor solo en `search` (modo `async`), o en la interfaz de red del contenedor (`netem`). |
| Trigger del fallo | ~2 s tras la primera búsqueda: E2a `ray-delay` sobre `s1/r0`; E2b `ray-delay` sobre `s1` (sus 3 réplicas); E2c `tc qdisc ... netem delay 200ms` en `ray-worker-2`; E2d `ray.kill(..., no_restart)` de las 3 réplicas de s0. Se retiran a los ~8 s (E2d no es recuperable en F1). |
| Evidencia recogida | `experiments/results/f1/f1-e2-*/`: ventanas, `client/timeline.csv`, logs `search.hedge` y `search.done` (con `partial` y `coverage`) del gateway. |
| Resultado observado | Ver la tabla. |
| Conclusión | Confirmada. **Toda** la política es código nuestro: plazo global, timeout por intento, hedge, parciales marcados con `coverage` y `missing_shards`, y cancelación con `ray.cancel` de lo pendiente. Ray no aporta nada de eso: solo transporta las llamadas. Un shard entero lento cuesta exactamente el plazo (~300 ms) y queda marcado. Una réplica lenta, si existe otra, casi no se nota. |
| Incertidumbre restante | Un solo nivel de retraso (500 ms) y solo `eventual`. No se midió `strong` con el primario lento (lo predecible es igual que E2b, porque `strong` solo usa el primario), ni la variante sin hedge. El retraso inyectado es dentro del actor, no pérdida de paquetes (F4). |

| Ejecución | Ventana | Búsquedas | Errores | Parciales (cobertura) | Hedges | p50 (ms) | p99 (ms) | Recall@10 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Base | todo | 2000 | 0 | 0 | 0 | 46 | 101 | 1,000 |
| E2a | antes / durante | 1257 / 743 | 0 | 0 | 19 | 50 / 44 | 120 / 153 | 1,000 |
| E2b | antes / durante / después | 1185 / 512 / 303 | 0 | 16 / 271 / 0 (0,75) | 289 | 50 / 303 / 44 | 306 / 322 / 81 | 0,963 |
| E2c | antes / durante / después | 343 / 1326 / 331 | 0 | 0 | 69 | 45 / 47 / 44 | 108 / 169 / 86 | 1,000 |
| E2d | antes / durante / después | 1235 / 309 / 456 | 0 | 86 / 309 / 456 (0,75) | 0 | 49 / 49 / 48 | 125 / 79 / 79 | 0,893 |

Hechos concretos:

- **E2b:**
  - Las 287 búsquedas parciales tardaron entre **302 y 362 ms**: el plazo de 300 ms más, como
    mucho, 62 ms de margen. Cumple G8 del contrato.
  - El recall medio de las parciales sale de (0,963 × 2000 − 1713) / 287 ≈ **0,74**: coincide
    con la cobertura (0,75).
  - Hubo búsquedas sin retraso dentro de la ventana "durante": el retraso se retira antes de que
    termine la comprobación de salud que cierra la ventana.
- **E2d:**
  - 851 parciales, todos con cobertura 0,75 y recall ≈ 0,75. No esperan al plazo: la réplica
    muerta falla al instante (p99 de 79 ms frente a 125 ms antes).
  - Los tests de contrato con fallos pasan sobre ese clúster: parcial explícito y `503` con
    `allow_partial = false`.
- **E2a y E2c:**
  - 0 parciales; el p99 sube entre 30 y 60 ms. Es el coste del hedge.
  - Hay pocos hedges (19 y 69) porque, tras el primer timeout, la sospecha local del gateway
    (2 s) pone esa réplica la última de la lista y deja de elegirla mientras dura.

## E3 — Escrituras y lecturas concurrentes sobre los mismos ids

| Campo | Contenido |
|---|---|
| Escenario | F12 (escrituras concurrentes en conflicto) + workload concurrente sobre una clave caliente. |
| Workload | 16 ids compartidos. 4 escritores hacen 2000 upserts con versión creciente: `metadata.ver = v` y `vector[0] = v`. El lock por id solo reparte versiones; las peticiones van en paralelo. 4 lectores hacen 2000 `GET` `eventual`, servidos por primario o backups. |
| Afirmación bajo prueba | "Vector y metadatos de una escritura se ven siempre juntos" (G3), aunque las llamadas a un actor async se intercalen y Ray no garantice su orden. |
| Predicción | 0 mezclas: ninguna lectura devuelve el `vector[0]` de una versión con el `ver` de otra. |
| Configuración | Común. |
| Trigger del fallo | Ninguno: es un experimento de concurrencia. |
| Evidencia recogida | `experiments/results/f1/f1-e3/`: `run.json` (`e3_check`), `client/histories.tar.gz` (incluye `e3_observations.jsonl`), logs de réplicas. |
| Resultado observado | 2000 upserts y 2000 lecturas sin errores. Checker: **2000 lecturas comprobadas, 0 mezclas, 0 inválidas**. p50 13 ms, p99 23 ms. |
| Conclusión | Confirmada, pero **no por el "buzón" de Ray**. El actor es async (hasta 64 llamadas a la vez) y la sonda de semántica de Ray mostró que Ray **no** respeta el orden de llamada. La atomicidad viene de que aplicar una entrada no tiene `await`; el orden, del `seq` del primario y del buffer por `seq` de los backups (`BackupLog`). En F2 lo mismo se consigue con la cola de comandos de un hilo de la réplica. |
| Incertidumbre restante | Lecturas por id, no búsquedas: no se midió cómo crece la latencia de búsqueda con la tasa de escrituras. 16 ids y 8 clientes son poca contención. El checker detecta mezclas dentro de una respuesta, no lecturas que retroceden en el tiempo (monotonía), que en `eventual` no se garantiza. |

## Conclusiones para el rediseño

Qué semántica de fallo **observamos** en lugar de asumirla (resumen; detalle en
[`03_mapa_dependencias_middleware.md`](03_mapa_dependencias_middleware.md)):

1. **Reiniciar no es recuperar.** Ray devuelve el proceso en 0,2 s, vacío y sin su rol. La
   versión nativa necesita **persistencia** (log + snapshot) y **puesta al día** desde las demás
   réplicas antes de declararse lista.
2. **Sin failover, un shard sin primario deja de escribir para siempre.** F2 necesita
   **elección de líder** con fencing (término) para que haya otro responsable sin split-brain.
3. **Con RF = 3 y W = 2, dos nodos caídos bloquean las escrituras de todos los shards.** El
   requisito de la defensa (dos fallos cualesquiera) obliga a RF = 5 con mayoría 3.
4. **La degradación de las búsquedas ya es nuestra y funciona.** Plazo, hedge y parciales
   marcados pasan a F2 sin cambios (`coordinator/`).
5. **El middleware tiene costes ocultos que hay que evitar en F2:**
   - Llamadas de directorio bloqueantes: `ray.get_actor` congeló el gateway.
   - Un actor de control colocado donde Ray quiso: el `Catalog` en un worker fue un punto
     único de fallo.
   - Un proxy (Ray Client) que hace `fork()` con hilos gRPC: con la versión de gRPC de la imagen
     offline se colgaba 1 de cada 4 conexiones; con la de la imagen oficial, no.

   En F2: ninguna llamada bloqueante en el bucle de eventos, membresía y mapa estáticos en la
   configuración de cada nodo, y canales gRPC directos.
