# RJ-14 — Lecturas en los tres niveles durante un fallo (G5–G7)

Tres ejecuciones de `experiments/runner_native.py --probe-reads`, cada una sobre un clúster nuevo con
volúmenes vacíos, lanzadas con `experiments/rj14_reads_under_faults.sh` y resumidas con
`python -m experiments.rj_analysis reads` ([`summary.json`](summary.json)). Carpetas:
[`f2-rj14-leader`](../f2-rj14-leader/report.md), [`f2-rj14-two-nodes`](../f2-rj14-two-nodes/report.md) y
[`f2-rj14-partition`](../f2-rj14-partition/report.md).

**Por qué.** En las ejecuciones anteriores del Compose el checker no recibió ninguna lectura
`read_your_writes`, y las `strong` que respondieron eran todas finales, con el clúster ya recuperado:
sus «0 violaciones» no decían nada de G6 ni de G7 **durante** un fallo.

## Registro

| Campo | Contenido |
|---|---|
| Escenario | (1) `node-kill` del nodo que lidera s0; (2) `node-kill` de ese nodo y del de un seguidor de s0; (3) partición `n1,n2\|n3,n4,n5` |
| Workload | E1 mixto como en RJ-05: 8 clientes del SDK, 5 000 vectores, 2 000 búsquedas y 2 000 escrituras. Por shard, un escritor y un lector del mismo id cada ~0,2 s. El lector pide `eventual`, `read_your_writes` con el último token del escritor y `strong`, **sin reintentos**: cada respuesta es la de un solo gateway |
| Afirmación | Con un fallo activo, cada lectura ve tanto como pidió o no responde: nunca un `strong` ni un RYW atrasado (G6, G7), ni una versión que nadie confirmó (G5) |
| Predicción | Escrita y versionada antes de la primera ejecución (commit `6949041`): [`05_predicciones_linea_r.md`](../../../../docs/fase3_verificacion/05_predicciones_linea_r.md), sección RJ-14 |
| Configuración | Código de `src/` y `deploy/` de la entrega; imagen `Dockerfile.offline`; S = 8, RF = 5, plazos de RJ-04; semilla 20261125; una máquina de 16 núcleos para los nodos y los clientes |
| Disparo | A los 2 s de carga; 10 s en (1) y (2), 15 s en (3) |
| Evidencia | Historias del SDK y su checker, `reads_in_fault` de `run.json`, logs de Raft y de los gateways, y el registro del anfitrión ([`host.jsonl`](host.jsonl): ejecución de calentamiento, 1–2 interrupciones ACPI/s y 0 avisos del kernel) |
| Resultado | Tablas de abajo: **0 violaciones y 0 escrituras confirmadas perdidas en las tres**, con lecturas de los tres niveles respondidas durante el fallo en los shards que perdieron su líder |
| Conclusión | G5–G7 se cumplen también con el fallo activo en los tres escenarios. Una de las predicciones de tiempo falló por 0,2 s, por cómo pregunta el lector y no por el sistema |
| Incertidumbre | Al final |

## Qué lecturas juzgó el checker

Lecturas que empezaron **y** se respondieron con el fallo activo. «Sin respuesta»: el gateway que tocaba
estaba en un nodo muerto. En las tres, 0 respuestas con una versión sin escritura confirmada que la
explique (`unmatched`).

| Ejecución | Shards sin líder | Nivel | Respondidas (en shards sin líder) | 503 | Sin respuesta |
|---|---|---|---:|---:|---:|
| `leader` (n4) | 1 | `eventual` | 312 (39) | 0 | 32 |
| | | `read_your_writes` | 314 (39) | 0 | 32 |
| | | `strong` | 309 (34) | 5 | 32 |
| `two-nodes` (n1, n2) | 5 | `eventual` | 259 (164) | 0 | 64 |
| | | `read_your_writes` | 262 (165) | 0 | 64 |
| | | `strong` | 244 (147) | 17 | 64 |
| `partition`, mayoría | 8 | `eventual` | 287 | 0 | 0 |
| | | `read_your_writes` | 287 | 0 | 0 |
| | | `strong` | 278 | 9 | 0 |
| `partition`, minoría | | `eventual` | 195 | 0 | 0 |
| | | `read_your_writes` | 16 | 186 | 0 |
| | | `strong` | **0** | 202 | 0 |

**¿Podían salir mal?** Un «0 violaciones» solo vale si había una respuesta equivocada posible:
- En los shards sin líder, 446 de las 459 `strong` respondidas y 447 de las 491 RYW empezaron cuando ya
  había una escritura de ese id confirmada **durante** el fallo: una réplica atrasada las habría
  contestado mal (`could_be_wrong`; en la partición, solo por la mayoría).
- Los RYW encontraron réplicas atrasadas de verdad: los gateways redirigieron 242 lecturas por id de una
  réplica `stale` al líder con el fallo activo.
- Por la minoría, en 186 de las 202 `strong` ya se había confirmado una escritura más nueva al otro
  lado: cualquier respuesta habría sido una violación. Y 15 llegaron mientras el líder viejo aún se
  creía líder: esperó a su mayoría hasta el plazo (~273 ms) y no respondió. Hubo dos nodos que se
  creían líderes a la vez, en términos distintos, durante 0,13–0,56 s en cada shard.
- Que el checker detecta una lectura así lo comprueba
  `tests/unit/test_runner_native.py::test_a_late_read_during_the_fault_fails_the_checker`.

**Los tres niveles, lado a lado, en la minoría.** Pasado el primer segundo del corte, `eventual`
respondió 187 veces, 186 con una versión atrasada (hasta 55 escrituras confirmadas por detrás) y siempre
la misma para cada id. `read_your_writes` y `strong`, por los mismos gateways y sobre los mismos ids,
dieron 503 en cuanto no podían cumplir: es la diferencia que promete el contrato.

## Predicción frente a lo medido

| Predicción | `leader` | `two-nodes` | `partition` | |
|---|---|---|---|---|
| 0 violaciones; los tres niveles respondidos donde se perdió el líder | sí | sí | sí | ✅ |
| `strong` de vuelta en los shards sin líder: hasta 2,1 / 2,3 / 2,3 s | 1,56 s | 1,76–1,86 s | 1,20–1,49 s en seis shards; **2,46 y 2,51 s** en s7 y s0 | ❌ por 0,2 s |
| Ningún 503 de `strong` en los shards que conservan su líder | 0 | 0 | no se dio: los 8 lo perdieron | ✅ |
| Minoría: ningún `strong`; ningún RYW pasados 4 s; `eventual` congelada | — | — | 0; 0 (el último, a 2,0 s); 8 de 8 ids | ✅ |
| `eventual` por la minoría: ≤ 5 con 503 | — | — | 0 | ✅ |
| RYW sin respuesta toda la elección: lo normal, 0 o 1 shards | 0 de 1 | 0 de 5 | 0 de 8 | no se vio |
| Gateway muerto: ≤ 32 lecturas perdidas por nivel y nodo | 32 | 64 (dos nodos) | — | ✅ |
| Parciales de búsqueda: 0 / 0 / 5–8, de ellos 3–6 con cobertura 0 | 0 | 0 | 7, de ellos 6 con cobertura 0 | ✅ |
| Una elección por shard sin líder; el mismo failover de siempre | 1; 1,60 s | 5; 1,38 s | 8; 1,88 s | ✅ |

**La que falló.** En s0 y s7 de la partición, `strong` volvió para el lector a 2,51 y 2,46 s. Los tres
gateways de la mayoría conocían al líder nuevo como tarde a 1,86 s. El lector pregunta a un gateway cada
~0,2 s, por turno y sin reintentos: llegó a n5 a ~1,75 s, justo antes de que lo supiera, y sus dos
turnos siguientes tocaban a n1 y n2, los de la minoría. El rango se calculó para el sistema, sin contar
ese turno. Un cliente normal reintenta en otro gateway y no lo espera: la primera escritura confirmada
de cada shard llegó como tarde a 1,88 s.

**La que no se vio.** Que un RYW se quede sin respuesta toda la elección exige que el líder muera en los
~30 ms que pasan entre confirmar y avisar a los seguidores. Se estimó un 10 % por shard sin líder; con
14 shards, no verlo tiene una probabilidad del 23 %. No confirma ni refuta la estimación.

## Incertidumbre restante

- Una ejecución por escenario.
- **Los lectores de los 8 shards van a la par:** empiezan a la vez y recorren los gateways en el mismo
  orden, así que en cada instante casi todos preguntan al mismo. No afecta a lo que juzga el checker,
  pero los tiempos de los 8 shards no son muestras independientes.
- En la partición, los 8 líderes estaban en la minoría. Es el caso más duro, pero deja sin ver el de un
  shard que conserva su líder en la mayoría (RJ-07 lo tuvo en 5 de 8).
- `summary.json` incluye medidas que se añadieron después de ver las ejecuciones (`could_be_wrong`,
  `last_gateway_knew_s`, `stale_redirects_of_gets` y las del líder aislado). Ninguna es criterio de la
  predicción.
- Mide que nada sale mal, no cuánto dura la ventana de lectura obsoleta: las `strong` de la sonda
  también llevan el índice confirmado a los seguidores y la acortan. Esa medida es F11/P5, en la Fase 3.
