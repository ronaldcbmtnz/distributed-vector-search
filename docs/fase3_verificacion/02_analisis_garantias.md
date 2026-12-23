# Análisis de garantías

> **Estado:** parte de safety (A1–A7, historias, invariantes, supuestos) escrita con el código
> entregado y la evidencia de la Fase 2. Pendiente: liveness y rendimiento (A8–A10, tarea J3-09) y
> actualizar la evidencia con la campaña de la Fase 3.
>
> Responde a dos preguntas del enunciado: *¿qué afirmaciones son garantías de safety/corrección y
> cuáles son objetivos de disponibilidad o rendimiento?* y *¿qué evidencia concreta las demuestra,
> limita o falsa?*

**Cómo leerlo.**
- **Safety:** se cumple siempre, falle lo que falle dentro del modelo de fallos. Un solo contraejemplo
  la refuta. **Liveness:** se cumple si hay bastantes componentes vivos y conectados.
  **Rendimiento:** un objetivo medido, sin promesa.
- Las referencias `fichero:línea` son las del tag **`v2-native`**. Rutas abreviadas: `raft/`,
  `replica.py`, `node/` y `persistence/` cuelgan de `src/dvs/native/`; `core/` y `coordinator/`, de
  `src/dvs/`.
- Un test demuestra la propiedad en los casos que recorre; un experimento, en la ejecución que se
  hizo. Ninguno la demuestra en general: por eso cada fila dice también **qué no cubre**.

## Tabla de afirmaciones

| # | Afirmación (garantía) | Tipo | Condiciones | Mecanismo que la sostiene (código) | Evidencia (test / experimento) | Resultado | Límites observados |
|---|---|---|---|---|---|---|---|
| A1 | Una escritura confirmada no se pierde (G1) | Safety | Parada y recuperación, disco intacto. Con ≤ 2 fallos además sigue disponible; con más, se conserva pero puede no servirse | Se persiste antes de responder: `replica.py:574` precede a `replica.py:578`. El líder cuenta su copia solo tras `advance` (`raft/node.py:289`). Solo se confirma por mayoría y del término actual (`raft/node.py:540-545`). Un voto exige un log al día (`raft/node.py:340`, `:350`). `fsync` por llamada (`persistence/file_store.py:159-177`) | `test_leader_crash_elects_a_new_leader_and_keeps_every_committed_write`, `test_fuzz.py` (500 semillas), `test_a_process_killed_mid_appends_keeps_every_acknowledged_entry`, `make test-native`. Compose: las 20 ejecuciones de la evidencia final | 0 perdidas de 350 001 escrituras confirmadas | Los experimentos matan procesos y contenedores, no la máquina: la caché de páginas sobrevive, así que **no prueban el `fsync`** (sí `test_every_call_is_durable_before_it_returns`, que observa las llamadas). Cada ejecución es una muestra |
| A2 | No hay dos historias por shard (*split-brain*) (G4) | Safety | Siempre | Un voto por término, persistido con la respuesta (`raft/node.py:350-352`). Un término mayor destituye (`raft/node.py:382`). Comprobación de `prev` y truncado solo de lo no confirmado (`raft/node.py:477`, `:501-503`). La minoría no reúne mayoría. Cada llamada nombra su destino (`dvs-to`) | `invariants.py` en cada tick del fuzz, tres mutaciones que el comprobador detecta (`test_mutations.py`), `test_minority_with_the_old_leader_commits_nothing_majority_keeps_going`, `test_a_reply_from_the_wrong_node_is_never_counted`. Compose: RJ-07 | 0 posiciones con dos escrituras; 0 confirmaciones de la minoría en dos particiones | Puede haber **dos nodos que se creen líderes a la vez** (en términos distintos) durante 1–2 s: no es *split-brain*, porque el viejo no confirma ni sirve `strong`. Un nodo bizantino queda fuera del modelo |
| A3 | Reintentar con el mismo `request_id` no reaplica (G2) | Safety | El cliente repite `id` y `request_id`. **Sin caducidad**: la tabla no se purga | La tabla de deduplicación es parte del estado replicado (`core/shard_core.py:68-77`, `:101`). Un duplicado en vuelo recibe el mismo resultado (`replica.py:730-736`) | `test_duplicate_that_reaches_the_log_twice_is_applied_once`, `test_two_of_five_gateways_die_and_every_write_is_applied_once`, `test_a_write_whose_answer_is_lost_is_applied_once`. Compose: checker (`duplicate_applied`) | 0 reaplicaciones | La tabla crece con cada escritura: es el precio de no caducar. Con un `request_id` nuevo es otra escritura. Falta el experimento F8/F9 en el Compose |
| A4 | `eventual` lee un prefijo de la historia confirmada del shard (G5) | Safety | Réplica lista | Solo se aplica lo comprometido y en orden (`raft/node.py:275`, `core/shard_core.py:63`). Un único hilo aplica y lee, y la posición se toma en el mismo turno (`replica.py:494`). Una réplica que vuelve no sirve hasta ponerse al día (`replica.py:667-687`) | `test_eventual_read_returns_the_applied_prefix_with_its_position`, `test_restarted_replica_serves_nothing_until_it_catches_up`, `test_when_every_replica_restarts_none_is_ready_with_an_empty_state`. Compose: 2 000 lecturas de E3, 304 por la minoría de RJ-07 y 1 024 con el fallo activo de RJ-14. Reinicio de los 5 nodos ([`restart-all`](../../experiments/results/f2/restart-all/README.md)): 0 respuestas incompletas sin marcar | 0 versiones fantasma, 0 mezclas | Sin cota de antigüedad: en una minoría aislada puede ser arbitraria. **No es monótona** entre réplicas. El checker solo puede refutar con `phantom` y `mixed`, y `phantom` deja de poder saltar en un id tras una escritura suya de resultado desconocido: por eso RJ-14 cuenta además las versiones sin escritura confirmada que las explique (0) |
| A5 | RYW y `strong` reflejan lo que prometen, o lo dicen (G6, G7) | Safety | Siempre | RYW: si la réplica no llegó al token, `stale` sin esperar (`replica.py:470-473`) y redirección al líder (`coordinator/scatter_gather.py:197-201`). `strong`: solo el líder, con *ReadIndex* confirmado por una mayoría (`raft/node.py:550-573`), tras la no-op de su término (`raft/node.py:553`) y esperando a aplicar ese índice (`replica.py:468`) | `test_stale_leader_never_serves_a_strong_read`, `test_strong_read_on_an_isolated_leader_never_returns_data`, `test_read_your_writes_on_a_lagging_replica_is_stale_at_once`. Compose: 304 de 304 `strong` por la minoría → 503 (RJ-07); en RJ-09, las 108 búsquedas con token propio vieron su escritura; **con el fallo activo** (RJ-14, [`rj14-reads`](../../experiments/results/f2/rj14-reads/README.md)), 841 RYW y 788 `strong` respondidas, y 190 de 190 `strong` por la minoría → 503 | 0 lecturas atrasadas | Una ejecución por escenario, y solo `get`: las búsquedas RYW y `strong` bajo fallos descansan en los tests y en RJ-09. Un RYW puede dar 503 toda la elección si el líder muere entre confirmar y avisar a los seguidores (visto en 3 shards, uno por ejecución) |
| A6 | Un resultado incompleto va siempre marcado (G8) | Safety | Siempre | Un shard sin respuesta acaba en `missing` (`coordinator/scatter_gather.py:255-274`); de ahí salen `partial` y `coverage` (`:302-303`), o 503 con `allow_partial = false` (`:276`) | `test_whole_shard_down_gives_marked_partial_quickly`, contrato con `-m faults` (RJ-03). Compose: parciales marcados en RJ-06, y 7 por partición en RJ-07 | Ningún parcial sin marcar en los tests | El arnés cuenta los parciales **que el gateway declara**. Solo el recall contra el resultado exacto delataría uno sin declarar: lo mide P3 |
| A7 | Con cobertura completa, el top-k es exacto y determinista (G9) | Safety | `coverage = 1`; exacto respecto al estado que leyó cada shard | Índice exacto con desempate por id también en el corte (`core/vector_store.py:94-115`), distancias acumuladas siempre en el mismo orden (`:117-128`) y fusión por (distancia, id) (`core/merge.py:21-30`) | `test_topk_matches_brute_force`, `test_ties_broken_by_id_including_at_cutoff`, `test_bit_identical_distances_regardless_of_insertion_order`, `test_merge_of_local_topk_equals_global_topk`. Compose: recall@10 = 1,000 (`f2-f4-loss5`) | Exacto | No hay corte global entre shards (G10): cada shard aporta su propio instante. La identidad bit a bit supone la misma versión de NumPy y la misma arquitectura en los 5 nodos |
| A8 | Búsquedas con cobertura completa con ≤ 2 fallos | Liveness | tras la ventana de detección | | | | _(J3-09)_ |
| A9 | Escrituras aceptadas tras `T_FAILOVER` | Liveness | mayoría conectada | | | | _(J3-09)_ |
| A10 | p99 de búsqueda ≤ objetivo | Rendimiento | W2, sin fallos | | | | _(J3-09)_ |

**La evidencia final** son 20 ejecuciones con el código entregado (más las tres de RJ-14 y el reinicio de los
5 nodos): las 12 de RJ-05…RJ-07
([`rj05-07-summary`](../../experiments/results/f2/rj05-07-summary/README.md)), el escenario de la
revisión ×3, la pausa, la pérdida del 5 % y E3
([`review-final`](../../experiments/results/f2/review-final/README.md)), y RJ-09 en Linux ×2. Las
350 001 son la suma de `writes.ok` de su comprobación de historias.

## Formulación de consistencia mediante historias observables

Notación: `w(v7)=1042` es una escritura de `v7` confirmada en la posición 1042 de su shard;
`r(v7)→1042`, una lectura que devuelve esa versión. El tiempo avanza hacia la derecha, y `‖` separa
operaciones concurrentes.

### `eventual` (G5)

| | Historia | Por qué |
|---|---|---|
| ✅ | A: `w(v7)=1042` · B: `r(v7)→1030` | Un prefijo más corto es un estado que existió |
| ✅ | B: `r(v7)→1042` · B: `r(v7)→1030` | No se prometen lecturas monótonas: la segunda la atendió otra réplica |
| ❌ | `r(v7)→1042`, y ninguna escritura de `v7` ocupa la 1042 | Versión fantasma: ningún prefijo la contiene (`phantom`) |
| ❌ | `r(v7)` = vector de 1042 con metadatos de 1030 | Dos escrituras mezcladas (`mixed`, G3) |

### `read_your_writes` (G6)

| | Historia | Por qué |
|---|---|---|
| ✅ | A: `w(v7)=1042` · A: `r(v7, token 1042)→1050` | Incluye el token y algo más nuevo |
| ✅ | A: `w(v7)=1042` · A: `search(token 1042)` → parcial, shard 3 `stale` | No llega al token, y lo dice |
| ✅ | A: `w(v7)=1042` · B, sin token: `r(v7)→1030` | La promesa es para quien presenta el token |
| ❌ | A: `w(v7)=1042` · A: `r(v7, token 1042)→1030` | Anterior a su token y sin declararlo (`read_your_writes`) |

### `strong` (G7)

| | Historia | Por qué |
|---|---|---|
| ✅ | A: `w(v7)=1042` · B: `r(v7)→1042` | Todo lo confirmado antes de empezar |
| ✅ | A: `w(v7)=1042` ‖ B: `r(v7)→1030` | Si son concurrentes, puede verla o no |
| ✅ | líder aislado, B: `r(v7)` → 503 | No puede garantizarlo, y no responde datos |
| ❌ | A: `w(v7)=1042` · B: `r(v7)→1030` | Lectura atrasada (`stale_strong_read`; si es la lectura final, `lost_write`) |
| ❌ | A: `delete(v7)=1043` · B: `r(v7)→1042` | Un borrado confirmado que reaparece (`resurrection`) |

### Escrituras y reintentos (G1, G2, G4)

| | Historia | Por qué |
|---|---|---|
| ✅ | A: `w(v7, req=x)` → 504 · A: `w(v7, req=x)=1042` | Resultado desconocido, y el reintento lo resuelve |
| ✅ | A: `w(v7, req=x)` → 503 · B: `r(v7)` la ve | Un 503 no dice que no se aplicó (contrato v1.2) |
| ❌ | `w(v7, req=x)=1042` y `w(v7, req=x)=1050` | Una petición aplicada dos veces (`duplicate_applied`) |
| ❌ | `w(v7)=1042` y `w(v9)=1042` en el mismo shard | Dos historias para una posición (`token_collision`) |

### Qué puede y qué no puede ver el checker

`experiments/history_checker.py` empareja cada lectura con la escritura que dejó la versión que
devolvió, por su posición. Un resultado desconocido puede explicar una lectura, pero ninguna está
obligada a mostrarlo. Sus propios tests (`tests/unit/test_history_checker.py`) construyen cada
historia prohibida y comprueban que la detecta. Sus límites:
- **Solo juzga escrituras y `get`.** Las búsquedas no pasan por él: las cubren `e3_checker.py`, el
  recall y RJ-09.
- **Un «0 violaciones» vale lo que valgan las lecturas que recibió.** Hay que mirar siempre el
  desglose `reads` de su salida. En la Fase 2 casi todas son `strong` finales, salvo en RJ-14, que
  añade `reads_in_fault`: cuántas de cada nivel se respondieron con el fallo activo.
- **Compara tiempos de clientes distintos**, así que todos tienen que correr en la misma máquina.

## Invariantes del sistema

| Invariante | Qué dice | Dónde se sostiene | Dónde se comprueba |
|---|---|---|---|
| *Election Safety* | Como mucho un líder por término | `raft/node.py:339-354` | `invariants.py` (`_election`); la mutación `double_vote` lo rompe y se detecta |
| *Log Matching* | Mismo (índice, término) ⇒ mismo prefijo | `raft/node.py:477` | `invariants.py` (`_log_matching`); mutación `no_prev_check` |
| *Leader Completeness* | Un líder nuevo tiene todo lo comprometido | `raft/node.py:340`, `:544` | `invariants.py` (`_election`); mutación `figure8` |
| *State Machine Safety* | Dos réplicas no aplican cosas distintas en la misma posición | `raft/node.py:275`, `core/shard_core.py:63` | `invariants.py` (`_state_machine`) |
| Orden local | `applied ≤ commit ≤ last_index` | `raft/node.py:266-300` | `invariants.py` (`_local_order`) |
| Nada comprometido se trunca | El truncado empieza después de `commit_index` | `raft/node.py:503` (aserción también en producción) | `test_heal_old_leader_adopts_the_new_term_and_truncates_its_uncommitted_entries` |
| Persistir antes de hablar | Ningún voto ni confirmación sale antes de estar en disco | `replica.py:574-578` | `test_vote_reply_is_sent_only_after_the_vote_is_persisted`, `test_storage_error_halts_the_replica_without_answering` |
| El disco siempre se puede recargar | Término y voto antes que las entradas de ese término | `replica.py:590-600` | `test_a_crash_between_the_writes_of_one_ready_leaves_a_store_that_restarts` |
| Vector y metadatos juntos | Los dos salen de la misma escritura | `core/shard_core.py:83`, un solo hilo por réplica (`replica.py:225`) | `test_concurrent_reads_never_see_vector_and_metadata_of_different_versions`, E3 |

Los cinco primeros se comprueban **después de cada tick** en una red simulada con retrasos, pérdidas,
duplicados, particiones y hasta 3 miembros caídos (`make test-raft-long`, 500 semillas). Las tres
mutaciones son la prueba de que el comprobador sirve: si siguiera en verde con un fallo puesto a
propósito, el fuzz no demostraría nada.

**Lo que el fuzz no cubre:** ejercita el núcleo puro (`RaftNode`), no el disco, gRPC ni la
concurrencia de `replica.py`. Esos los cubren sus tests y `make test-native`, con procesos reales pero
muchas menos combinaciones de fallos.

## Puntos únicos de fallo y supuestos residuales

**Dentro del modelo de fallos no queda ningún punto único:** cualquier componente puede caer, y otro
más a la vez (informe §5.1). El sistema sí descansa en estos supuestos:

| Supuesto | Qué pasa si falla | Por qué se acepta |
|---|---|---|
| **Una sola máquina**: los 5 nodos comparten núcleo, CPU, disco físico y firmware | Si cae, cae todo. Si se congela, se congelan los 5 a la vez: pasó en la evidencia final (paradas de 1–3 s), sin violaciones de safety pero con parciales y elecciones | El curso pide ejecución local. Los contenedores simulan dominios de fallo, no los son |
| **Disco intacto** de cada réplica | Un log corrupto deja la réplica caída (cuenta como un fallo). Borrarla y arrancarla vacía **no es seguro**: votaría sin recordar lo confirmado (`persistence/file_store.py:19-25`) | Reincorporar una réplica vacía exige un miembro sin voto, y la membresía es estática (D11) |
| **Durabilidad ante un corte de luz** | El diseño la busca (`fsync` antes de responder), pero ningún experimento la prueba | Exigiría cortar la corriente o una máquina virtual; se declara |
| **Configuración estática e idéntica** en los 5 nodos | Un fichero distinto en un nodo rompe las suposiciones de quórum y reparto; nada lo detecta en ejecución | Es un fichero versionado que se monta igual en todos |
| **Red interna confiable, nodos no bizantinos** | Quien alcance la red interna puede hablar como un nodo | Fuera del alcance (D16) |
| **Relojes** | **Ninguna garantía de safety depende de ellos.** Un reloj monotónico lento o rápido solo cambia cuándo se sospecha o se vota | *ReadIndex* en vez de *lease* de líder, justo por esto |
