# RJ-04 — Calibración de plazos y capacidad (Compose con el nodo real)

Mediciones de `experiments/rj04_calibration.sh` (orquesta un clúster nuevo con volúmenes vacíos
por medición) y `experiments/rj04_calibration.py` (carga una vez y mide durante un tiempo fijo;
cuenta los eventos de los logs en la ventana medida, porque los contenedores comparten el reloj
monotónico del anfitrión). Configuración: imagen `Dockerfile.offline`, S = 8, RF = 5, una sola
máquina de 16 núcleos para los 5 nodos y los clientes.

## Criterios, fijados antes de medir (planificación del 2026-12-17)

Se escribieron y aprobaron antes de la primera medición; aquí se copian tal cual:

| Parámetro | Criterio |
|---|---|
| `map_cache_ttl` | 0 en F2: el mapa es una lectura en memoria del seguimiento de líderes (sin medida previa: lo decide el desglose de la sección 1) |
| `status_poll_ms` | 250 ms si la CPU en reposo sube **menos de 2 puntos** por nodo frente a 1000 ms; si no, 500 ms |
| `attempt` | Se queda en 120 ms salvo que los *hedges* pasen del **5 %** de las llamadas a un shard por debajo de la capacidad N; entonces, ~p99 + margen |
| `write` | `max(1000 ms, 4 × p99,9 de las escrituras con netem de 200 ms en el líder)`, redondeado a 250 ms; **si sale ≥ 2000 ms, se queda en 2000** |
| Plazos de Raft | Se quedan si hay **0 elecciones** en dos cargas sostenidas de ≥ 10 min (la de la campaña y la de la capacidad); si no, diagnóstico antes de ensanchar el rango |
| S | Se queda en 8 salvo que S = 4 o S = 16 cambien la capacidad más de un 10 % de forma consistente |
| RNF-2 | N = el mayor caudal con 0 % de parciales; objetivo "hasta N búsquedas/s, p99 ≤ X ms, sin parciales" |

Contenido de cada carpeta: `result-*.json` (lo medido y la ventana), `config.native.yaml` (la
configuración exacta de esa ejecución), `faults.jsonl` si hubo fallo, y `raft-events.jsonl` (los
eventos `raft.*` de los 5 storage: la evidencia de las elecciones). Los logs completos y las
historias no se archivan por tamaño (cientos de MB); los recuentos y el checker están en los
`result-*.json`. `rj04-step-*.out`: la salida de cada tanda.

## Resultado: qué cambia

| Parámetro | Antes | Después | Medida que lo decide |
|---|---|---|---|
| `timeouts_ms.map_cache_ttl` | 2000 | **0** (solo F2) | Causa del failover de 3,5–3,7 s en la clase E de RJ-05 (desglose abajo); en F2 el mapa es una lectura en memoria |
| `gateway.status_poll_ms` | 1000 | **500** | CPU en reposo: +1,0 punto por nodo con 500 ms, +2,9 con 250 ms (criterio: < 2) |
| `timeouts_ms.write` | 2000 | 2000 | Escrituras con netem de 200 ms en el líder: p99,9 611 ms; criterio `max(1000, 4 × p99,9)` ≥ 2000 → se queda |
| `timeouts_ms.attempt` | 120 | 120 | Por debajo de la capacidad, < 2 % de las llamadas a un shard lanzan *hedge* (criterio: 5 %) |
| `raft.heartbeat_ms`, `election_timeout_ms`, `rpc_timeout_ms` | 100, [1000, 2000), 500 | igual | **0 elecciones** en 10 min de carga sostenida (dos cargas) |
| `cluster.num_shards` | 8 | 8 | S = 16 claramente peor; S = 4 sin ventaja consistente (abajo) |
| RNF-2 (spec 001) | p99 ≤ 300 ms con 16 clientes | **hasta 25 búsquedas/s con p99 ≤ 200 ms y sin parciales** (100 000 vectores) | Capacidad medida (abajo) |

## 1. Desglose del failover de la clase E (antes de calibrar)

| Campo | Contenido |
|---|---|
| Escenario | Clase E de RJ-05 (`f2-rj05-e-two-nodes`, evidencia anterior a RJ-04): `docker kill` de n1 y n2 |
| Evidencia | Historia de la sonda de escritura del shard s1 y logs de storage y gateways |
| Resultado | t = 0 con los dos fallos aplicados: +0,97 s `raft.leader_elected` de `s1/n4`; +1,86–1,88 s `leader.changed n1→n4` en los 3 gateways vivos (sondeo de 1 s); de +0,06 a +3,57 s cada escritura recibe 503 en los 3 gateways; +3,77 s primera escritura confirmada |
| Conclusión | Entre +1,9 y +3,8 s el gateway ya conoce al líder nuevo pero el coordinador usa su copia del mapa hasta que caduca (`map_cache_ttl` = 2 s): `WriteCoordinator._write_shard` solo la invalida con `not_leader`, y un líder muerto no responde nada |

Comprobado sin Docker: `tests/unit/native/test_gateway.py::test_writes_follow_a_dead_leader_s_successor_within_one_poll`
(clúster falso, líder muerto sin pista): con los valores desplegados la escritura llega al líder
nuevo en < 1 s; con `map_cache_ttl` = 2000, no.

## 2. Coste del sondeo de `Status` (RJ-04c)

| Campo | Contenido |
|---|---|
| Workload | Ninguno: clúster en reposo tras 20 s de arranque; `docker stats` durante 60 s (30 muestras por contenedor) |
| Afirmación | Sondear cada 250 ms cuesta menos de 2 puntos de CPU por nodo |
| Resultado | Media de los 5 contenedores (dos tandas): 1000 ms → 23,9 y 22,3 %; 500 ms → 24,1 %; 250 ms → 25,9 y 26,1 %. n1 va 5 puntos por encima de los demás en todas (lidera más shards al arrancar) |
| Conclusión | 250 ms incumple el criterio (+2,9); **500 ms** (+1,0) |
| Incertidumbre | El ruido entre tandas es de ~1,5 puntos. El reposo (~22 % por contenedor) es más alto que el ~10 % de R-16 con procesos locales: latidos de 8 grupos, keepalive HTTP/2 y el propio Docker; no cambia ninguna decisión |

Carpetas: `rj04-cpu-poll1000`, `rj04-cpu-poll1000-r2`, `rj04-cpu-poll500-r2`, `rj04-cpu-poll250`,
`rj04-cpu-poll250-r2`.

## 3. Capacidad de búsqueda (RJ-04d, RNF-2)

| Campo | Contenido |
|---|---|
| Workload | 100 000 vectores (d = 128) cargados en 61 s; solo búsquedas `eventual`, k = 10, plazo 300 ms, clientes en bucle cerrado sin reintentos repartidos entre los 5 gateways, 60 s por punto |
| Afirmación | Existe un caudal N con 0 % de parciales; por encima, respuestas dentro del plazo y marcadas (G8) sin elecciones |
| Predicción | ~30 búsquedas/s, como R-16 en local |

| Clientes | Respuestas/s | p50 | p99 | Parciales | Fuera de plazo (G8) | *Hedges* por búsqueda | Elecciones |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 17,5 | 56 ms | 94 ms | 0 % | 0 | 0,04 | 0 |
| 2 | **27,4** | 70 ms | 167 ms | **0 %** | 0 | 0,11 | 0 |
| 4 | 33,8 | 113 ms | 251 ms | 0,34 % | 0 | 1,08 | 0 |
| 8 | 27,5 | 304 ms | 311 ms | 74 % | 0 | 7,23 | 0 |

Conclusión: N ≈ 27/s; se declara **25 búsquedas/s con p99 ≤ 200 ms y sin parciales**, con margen
también para la carga mixta (sección 4: 22/s con 99 escrituras/s, p99 182 ms). Por encima, G8 se
cumple siempre (0 respuestas fuera de plazo) y no hay elecciones.

Cómo leer la fila de 8 clientes: con el 74 % de respuestas cortadas al plazo, 8 clientes en bucle
cerrado dan como mucho 8 / 0,3 s ≈ 27 respuestas/s, completas o no: esa cifra no es trabajo útil.
Casi cada llamada a un shard lanza su *hedge* (7,2 por búsqueda de 8 shards; como mucho uno por
shard, así que la carga de las réplicas se duplica como mucho). R-16 midió la misma capacidad sin
*hedge*, así que el *hedge* no causa la saturación; su efecto en el trabajo útil bajo sobrecarga
(F16/F17) queda para la Fase 3 (la herramienta registra ya la cobertura de cada búsqueda:
`full_per_second`).

**S (RJ-04h, opcional).** Mismo workload con 2 y 4 clientes:

| S | 2 clientes | 4 clientes |
|---:|---|---|
| 4 | 31,0/s, p99 115 ms, 0 % parciales | 29,3/s, p99 274 ms, 0,68 % |
| 8 | 27,4/s, p99 167 ms, 0 % | 33,8/s, p99 251 ms, 0,34 % |
| 16 | 19,8/s, p99 232 ms, 0,25 % | 22,1/s, p99 305 ms, 4,8 % |

S = 16 es peor en todo (más llamadas por búsqueda sobre el mismo GIL). Entre 4 y 8 la ventaja
cambia de lado con la carga y es del orden del ruido de una ejecución de 60 s; S = 8 se queda
(además, cambiarlo invalidaría la evidencia y la traza de §4). Carpetas `rj04-capacity`,
`rj04-shards4`, `rj04-shards16`.

## 4. Carga sostenida sin elecciones espurias (RJ-04e)

| Campo | Contenido |
|---|---|
| Workload | (1) la de la campaña: 5 000 vectores, 4 escritores del SDK (`sdk_writers.py`: sobrescrituras y borrados con failover entre los 5 gateways y lectura `strong` final) + 4 clientes de búsqueda, 600 s. (2) en la capacidad: 100 000 vectores, 2 escritores + 2 clientes de búsqueda, 600 s |
| Afirmación | 0 elecciones con carga normal sostenida (criterio de hecho de RJ-04) |
| Evidencia | Contador `elections` de `Status` antes y después, y `raft.election_started` en los logs de la ventana; checker de historias |

| Carga | Búsquedas | Escrituras | Elecciones | `write.timeout` | Checker |
|---|---|---|---:|---:|---|
| (1) campaña | 121/s, p99 113 ms, 0 parciales | 178/s, p99 93 ms, p99,9 213 ms, máx 277 ms | **0** | 0 | 0 violaciones (107 154 escrituras, 400 lecturas finales) |
| (2) capacidad | 22,1/s, p99 182 ms, 3 parciales de 13 261 | 99/s, p99 89 ms, p99,9 387 ms, máx 567 ms | **0** | 0 | 0 violaciones (59 537 escrituras, 200 lecturas finales) |

Conclusión: los tiempos de Raft se quedan. Las elecciones de más que se vieron en 2 de 8
ejecuciones de pares de RJ-05 ocurrieron con fallos inyectados; sin fallos, ninguna. RJ-04g
(diagnóstico de elecciones espurias) no hizo falta. Carpetas `rj04-soak-campaign`,
`rj04-soak-capacity`.

## 5. Plazo de escritura (RJ-04f)

| Campo | Contenido |
|---|---|
| Workload | 4 escritores del SDK, 60 s, 5 000 vectores; `netem` de 200 ms en el nodo que lideraba s0 (n2) desde 10 s antes |
| Resultado | 1 206 escrituras confirmadas: p50 11 ms, p99 426 ms, p99,9 611 ms, máx 611 ms; 0 `write.timeout`, 0 elecciones, checker 0 violaciones |
| Conclusión | `max(1000, 4 × 611)` = 2444 ≥ 2000: el plazo de escritura se queda en 2000 ms |
| Incertidumbre | netem en un nodo retrasa también a su gateway (1 de cada 5 peticiones del SDK pasa por él), así que la cifra mezcla los dos tramos; se declara así (G8 supone sano el tramo cliente → gateway). Desde RJ-12, `netem` con `scope=cluster` retrasa solo lo que va al resto del clúster (`../rj12-netem-cluster/`) |

Carpeta `rj04-netem-write`.

## 6. Hallazgo: rechazos de `AppendEntries` durante la carga masiva

En las ejecuciones que cargan 100 000 vectores aparecen miles de `raft.append_rejected` y decenas
de `raft.peer_unreachable` (`DEADLINE_EXCEEDED`), **todos durante la carga por lotes de 500**
(los primeros 60–90 s) y ninguno en las ventanas medidas; con 178 escrituras/s sostenidas
durante 10 min, 0 rechazos. Ya pasaba antes de RJ-04 (5 422 rechazos en `f2-rj06-proc-kill`).
Mecanismo: el líder avanza `next_index` de forma optimista (`raft/node.py`, `_send_append`) y
manda el lote siguiente sin esperar la respuesta del anterior; si el anterior llega después o
vence su plazo de 500 ms, el seguidor rechaza el nuevo (`prev_log_index` más allá de su log), el
líder retrocede y reenvía, y la copia repetida se ignora. Es la comprobación de Log Matching
haciendo su trabajo: ni elecciones, ni renuncias, ni violaciones del checker; el coste es trabajo
repetido durante cargas por lotes. Mejora posible para la Fase 3: limitar los envíos en vuelo por
seguidor tras un rechazo.

## 7. Validación con los valores finales (RJ-04i)

| Campo | Contenido |
|---|---|
| Escenario | Las 12 ejecuciones de RJ-05…RJ-07 (`experiments/rj05_07.sh`), repetidas completas con la configuración final y archivadas en lugar de las anteriores |
| Afirmación | La calibración no rompe ninguna garantía y acorta el failover de la clase E a ≈ elección + sondeo |
| Predicción | Clase E ~1,5 s (antes 3,5–3,7 s); el resto igual o mejor |
| Resultado | 0 violaciones, 0 perdidas y cobertura completa en las 12. Clase E: **1,6 y 1,9 s** (antes 3,7 y 3,5 s); partición: **1,8 y 2,0 s** (antes 3,4 y 2,8 s); clases B, D y F: 1,1–1,5 s; recuperación con 100 000 vectores: 8 réplicas listas en 2,3 s. Las elecciones son exactamente una por shard que perdió su líder en las 8 ejecuciones de pares (antes, una de más en 2 de 8). Escrituras no confirmadas durante la ventana en E: 38 y 31 (antes 115 y 119) |
| Conclusión | Predicción cumplida. Detalle y tabla antes/después en `../rj05-07-summary/README.md` |
