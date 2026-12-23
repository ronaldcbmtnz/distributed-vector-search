# RJ-14 — Lecturas en los tres niveles durante un fallo (G5–G7)

Tres ejecuciones de `experiments/runner_native.py --probe-reads`, cada una sobre un clúster nuevo con
volúmenes vacíos, lanzadas con `experiments/rj14_reads_under_faults.sh` y resumidas con
`python -m experiments.rj_analysis reads` ([`summary.json`](summary.json)). Carpetas:
[`f2-rj14-leader`](../f2-rj14-leader/report.md), [`f2-rj14-two-nodes`](../f2-rj14-two-nodes/report.md) y
[`f2-rj14-partition`](../f2-rj14-partition/report.md).

**Por qué.** En las ejecuciones anteriores del Compose el checker no recibió ninguna lectura
`read_your_writes`, y las `strong` que respondieron eran todas finales, con el clúster ya recuperado:
sus «0 violaciones» no decían nada de G6 ni de G7 **durante** un fallo.

**Dos tandas.** La primera (commit `6949041`) se hizo antes del arreglo de la réplica que se daba por
lista antes de tiempo ([`../restart-all/README.md`](../restart-all/README.md)); la que se describe aquí es la
final, con el arreglo (commit `5ee6115`). El registro de la primera está en el historial de este fichero
(commit `d186c66`): 2 763 lecturas respondidas con el fallo activo y 0 violaciones.

## Registro

| Campo | Contenido |
|---|---|
| Escenario | (1) `node-kill` del nodo que lidera s0; (2) `node-kill` de ese nodo y del de un seguidor de s0; (3) partición `n1,n2\|n3,n4,n5` |
| Workload | E1 mixto como en RJ-05: 8 clientes del SDK, 5 000 vectores, 2 000 búsquedas y 2 000 escrituras. Por shard, un escritor y un lector del mismo id cada ~0,2 s. El lector pide `eventual`, `read_your_writes` con el último token del escritor y `strong`, **sin reintentos**: cada respuesta es la de un solo gateway |
| Afirmación | Con un fallo activo, cada lectura ve tanto como pidió o no responde: nunca un `strong` ni un RYW atrasado (G6, G7), ni una versión que nadie confirmó (G5) |
| Predicción | Escrita y versionada antes de la primera tanda, y sin cambios para la segunda: [`05_predicciones_linea_r.md`](../../../../docs/fase3_verificacion/05_predicciones_linea_r.md), sección RJ-14 |
| Configuración | Código de la entrega; imagen `Dockerfile.offline`; S = 8, RF = 5, plazos de RJ-04; semilla 20261125; una máquina de 16 núcleos para los nodos y los clientes |
| Disparo | A los 2 s de carga; 10 s en (1) y (2), 15 s en (3) |
| Evidencia | Historias del SDK y su checker, `reads_in_fault` de `run.json`, logs de Raft y de los gateways, y el registro del anfitrión de toda la tanda (`../rj05-07-summary/host-final.jsonl`) |
| Resultado | Tablas de abajo: **0 violaciones y 0 escrituras confirmadas perdidas en las tres**, con lecturas de los tres niveles respondidas durante el fallo en los shards que perdieron su líder |
| Conclusión | G5–G7 se cumplen también con el fallo activo en los tres escenarios. Dos predicciones de detalle fallaron, por cómo pregunta el lector y no por el sistema |
| Incertidumbre | Al final |

## Qué lecturas juzgó el checker

Lecturas que empezaron **y** se respondieron con el fallo activo. «Sin respuesta»: el gateway que tocaba
estaba en un nodo muerto. En las tres, 0 respuestas con una versión sin escritura confirmada que la
explique (`unmatched`).

| Ejecución | Shards sin líder | Nivel | Respondidas (en shards sin líder) | 503 | Sin respuesta |
|---|---|---|---:|---:|---:|
| `leader` (n2) | 3 | `eventual` | 306 (118) | 0 | 32 |
| | | `read_your_writes` | 302 (114) | 4 | 32 |
| | | `strong` | 288 (101) | 17 | 32 |
| `two-nodes` (n1, n2) | 6 | `eventual` | 248 (192) | 0 | 64 |
| | | `read_your_writes` | 247 (189) | 3 | 64 |
| | | `strong` | 230 (173) | 19 | 64 |
| `partition`, mayoría | 6 | `eventual` | 284 | 0 | 0 |
| | | `read_your_writes` | 281 | 1 | 0 |
| | | `strong` | 270 | 10 | 0 |
| `partition`, minoría | | `eventual` | 186 | 1 | 0 |
| | | `read_your_writes` | 11 | 178 | 0 |
| | | `strong` | **0** | 190 | 0 |

**¿Podían salir mal?** Un «0 violaciones» solo vale si había una respuesta equivocada posible:
- En los shards sin líder, 463 de las 472 `strong` respondidas y 466 de las 513 RYW (en la partición, por la
  mayoría) empezaron cuando ya había una escritura de ese id confirmada **durante** el fallo: una réplica
  atrasada las habría contestado mal (`could_be_wrong`).
- Los RYW encontraron réplicas atrasadas de verdad: los gateways redirigieron 203 lecturas por id de una
  réplica `stale` al líder con el fallo activo.
- Por la minoría, en 179 de las 190 `strong` ya se había confirmado una escritura más nueva al otro
  lado: cualquier respuesta habría sido una violación. Y 8 llegaron mientras el líder viejo aún se
  creía líder: esperó a su mayoría hasta el plazo (~273 ms) y no respondió. En cuatro de los seis shards hubo
  dos nodos que se creían líderes a la vez, en términos distintos, durante 0,1–0,9 s.
- Que el checker detecta una lectura así lo comprueba
  `tests/unit/test_runner_native.py::test_a_late_read_during_the_fault_fails_the_checker`.

**Los tres niveles, lado a lado, en la minoría.** Pasado el primer segundo del corte, `eventual`
respondió 179 veces, 175 con una versión atrasada (hasta 55 escrituras confirmadas por detrás) y siempre
la misma para cada id. `read_your_writes` y `strong`, por los mismos gateways y sobre los mismos ids,
dieron 503 en cuanto no podían cumplir: es la diferencia que promete el contrato.

## Predicción frente a lo medido

| Predicción | `leader` | `two-nodes` | `partition` | |
|---|---|---|---|---|
| 0 violaciones; los tres niveles respondidos donde se perdió el líder | sí | sí | sí | ✅ |
| `strong` de vuelta en los shards sin líder: hasta 2,1 / 2,3 / 2,3 s | 1,41–2,02 s | 1,23–1,84 s | 1,40–1,57 s en cuatro shards; **2,33 y 2,42 s** en s4 y s2 | ❌ por 0,1 s |
| Ningún 503 de `strong` en los shards que conservan su líder | 0 | 0 | 0 (por la mayoría) | ✅ |
| Minoría: ningún `strong`; ningún RYW pasados 4 s; `eventual` congelada | — | — | 0; 0 (el último, a 2,2 s); 8 de 8 ids | ✅ |
| `eventual` por la minoría: ≤ 5 con 503 | — | — | 1 | ✅ |
| RYW sin respuesta toda la elección: lo normal, 0 o 1 shards | 1 (s6) | 1 (s6) | 1 (s3) | ✅ |
| Gateway muerto: ≤ 32 lecturas perdidas por nivel y nodo | 32 | 64 (dos nodos) | — | ✅ |
| Parciales de búsqueda: 0 / 0 / 5–8, de ellos 3–6 con cobertura 0 | 0 | 0 | 5, de ellos **1** con cobertura 0 | ❌ el reparto |
| Una elección por shard sin líder; el mismo failover de siempre | 3; 1,65 s | 6; 1,32 s | 6; 2,14 s | ✅ |

**El RYW que se queda esperando.** Era la predicción menos obvia, y se cumplió: en un shard de cada ejecución
la última escritura se confirmó 0,15–0,21 s antes de que constara el fallo, el líder murió sin avisar del commit a
nadie y ese token dio 503, casi siempre en pocos ms, por todos los gateways vivos hasta que hubo líder nuevo (a 1,0–1,3 s).
Después, las mismas lecturas respondieron bien. No es un error: ninguna réplica viva podía demostrar que
tenía la escritura, y ninguna fingió tenerla. En la primera tanda no se había dado en ninguno de sus 14 shards.

**Las que fallaron**, las dos por la sonda:
- *`strong` a 2,33 y 2,42 s.* Los tres gateways de la mayoría conocían al líder nuevo a 1,90 s, dentro del rango.
  El lector pregunta a un gateway cada ~0,2 s, por turno y sin reintentos, y sus dos turnos siguientes
  tocaban a los de la minoría. En la primera tanda pasó lo mismo (2,46 y 2,51 s): el rango se calculó
  para el sistema, sin contar ese turno. Un cliente normal reintenta en otro gateway.
- *Un solo parcial con cobertura 0.* El total es el previsto (5), pero los otros cuatro llegaron con cobertura
  0,125–0,375: los `get` de la sonda desacompasaron los turnos de los shards más que en la simulación. En la primera
  tanda fueron 7, 6 de ellos con cobertura 0.

## Incertidumbre restante

- Una ejecución por escenario en cada tanda.
- **Los lectores de los 8 shards van a la par:** empiezan a la vez y recorren los gateways en el mismo
  orden, así que en cada instante casi todos preguntan al mismo. No afecta a lo que juzga el checker,
  pero los tiempos de los 8 shards no son muestras independientes.
- `summary.json` incluye medidas que se añadieron después de ver la primera tanda (`could_be_wrong`,
  `last_gateway_knew_s`, `stale_redirects_of_gets` y las del líder aislado), y `ryw_blocked` cuenta desde la segunda
  hasta la elección del líder nuevo, no hasta que vuelve `strong`, que es lo que decía la predicción.
- Mide que nada sale mal, no cuánto dura la ventana de lectura obsoleta: las `strong` de la sonda
  también llevan el índice confirmado a los seguidores y la acortan. Esa medida es F11/P5, en la Fase 3.
