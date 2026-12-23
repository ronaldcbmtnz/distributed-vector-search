# 1. Servicio y garantías

Esta sección define **qué promete el sistema a quien lo usa**. Las secciones 2 a 5 explican cómo
lo cumple. Las garantías llevan la numeración del contrato observable (G1–G10,
[`../fase1_ray/01_contrato_api.md`](../fase1_ray/01_contrato_api.md) §5), que se congeló al
cerrar la Fase 1: la Fase 2 cumple el mismo contrato, sin cambios, y además lo cumple ante dos
fallos simultáneos.

## 1.1 Clientes

**Aplicaciones** que guardan vectores (embeddings) con metadatos y piden los k más parecidos a
uno dado, con filtros sobre los metadatos. Acceden por HTTP/JSON a cualquiera de los **5
gateways**, uno por nodo (§2):
- con el **SDK de referencia** (`dvs.client`, síncrono y asíncrono) o su CLI `dvs`. El SDK genera
  el `request_id` de cada escritura, reintenta con el mismo `request_id`, cambia de gateway
  cuando uno no contesta (§3.1) y guarda los tokens que necesita `read_your_writes`;
- o con HTTP directo, siguiendo el contrato.

Cada cliente se identifica con una **API key**, que tiene permisos de lectura y/o escritura **por
colección**. Pueden ser muchos y concurrentes: cada gateway aplica un límite de peticiones por
clave y una admisión acotada, y lo que excede se rechaza con 429 en lugar de encolarse sin
límite (§3.2). La capacidad que se ofrece se fija con las mediciones de la calibración (§1.6).

**El operador**, que despliega los 5 nodos (`make up-native`), observa (`/v1/metrics`,
`/v1/admin/status` con una clave de administración y los logs JSON de cada proceso) e inyecta
fallos para los experimentos (`experiments/faults_native.py`).

## 1.2 Operaciones

| Operación | Petición | Efecto observable | Permiso |
|---|---|---|---|
| `upsert` | `PUT /v1/collections/{c}/vectors/{id}` | Crea o reemplaza vector y metadatos. Devuelve el **token** `{shard, seq}`: la posición de la escritura en la historia de su shard. | escritura |
| `insert` | `POST …/vectors` | Como `upsert`, pero falla con `already_exists` (409) si el id existe. | escritura |
| `update` | `PATCH …/vectors/{id}` | Cambia el vector y/o los metadatos. Falla con `not_found` (404) si no existe. | escritura |
| `delete` | `DELETE …/vectors/{id}` | El id deja de aparecer. Devuelve token e indica si existía. | escritura |
| lote | `POST …/vectors:batch` | Hasta 1000 upserts. Un resultado y un token **por elemento**, sin atomicidad entre ellos. | escritura |
| `get` | `GET …/vectors/{id}` | El vector vigente con su `seq`, o `not_found`. Admite los tres niveles de consistencia. | lectura |
| `search` | `POST …/search` | Top-k por distancia (L2 o `1 − cos`), con filtro opcional, nivel de consistencia y plazo. Declara `partial`, `coverage`, `missing_shards` y el detalle por shard. | lectura |

Toda escritura lleva un `request_id` (obligatorio): la escritura lógica es el par (`id`,
`request_id`). Los errores que se pueden reintentar son 429, 503 y 504. Un **504
(`deadline_exceeded`) significa resultado desconocido**: la escritura pudo aplicarse o no, y se
resuelve reintentándola con el mismo `request_id` (G2). **Un 503 en una escritura también puede
serlo**: si el proceso del líder muere con la escritura ya recibida, el gateway ve la conexión
cortada y responde 503, aunque la escritura quedara confirmada en la mayoría (contrato v1.2).
El remedio es el mismo, y el SDK ya lo hace solo. El contrato completo, con límites y
códigos de error, está en [`../fase1_ray/01_contrato_api.md`](../fase1_ray/01_contrato_api.md).

## 1.3 Resultados observables prometidos

Cada garantía se cuenta como una **historia**: lo que un cliente hace y lo que puede observar.
Después va lo que **nunca** observará y dónde se comprueba. "Confirmada" significa que el
cliente recibió 2xx; "dos fallos" significa dos componentes cualesquiera a la vez: dos procesos,
dos nodos, o un proceso y otro nodo (§1.5).

### G1. Una escritura confirmada no se pierde

**Historia.** A hace `upsert` de `v7` y recibe 200 con el token `{shard: 3, seq: 1042}`. Después
caen dos componentes, por ejemplo el nodo que lideraba el shard 3 y otro nodo. Cuando el shard
vuelve a responder, un `get` de `v7` con `strong`, hecho por A o por cualquier otro cliente,
devuelve esa versión o una posterior (otra escritura sobre `v7` que la reemplazó o la borró).

**Nunca observará** que `v7` vuelva a una versión anterior a 1042, ni que desaparezca sin un
`delete` posterior.

**Por qué.** El 200 solo se envía cuando la escritura está guardada con `fsync` en una mayoría (3
de las 5 réplicas del shard). Dos fallos dejan al menos una de esas 3, y cualquier líder futuro
la tiene (§3.4, §3.6).

**Evidencia.**
- `tests/integration/native/test_five_processes.py::test_kill_9_of_a_leader_elects_another_and_loses_no_confirmed_write`:
  5 procesos reales, `kill -9` del líder en mitad de escrituras, ninguna confirmada perdida.
- `tests/unit/native/persistence/test_file_store.py`: un `kill -9` en mitad de una escritura no
  pierde lo que ya devolvió, y un registro dañado impide arrancar en lugar de olvidar entradas.
- `tests/unit/native/test_gateway_failover.py::test_two_of_five_gateways_die_and_every_write_is_applied_once`:
  dos gateways mueren con SIGKILL a mitad de 60 escrituras; todas quedan aplicadas.
- `experiments/history_checker.py` (`lost_write`): en cada experimento, una lectura `strong`
  final de cada id escrito, comparada con lo confirmado (§1.6).

### G2. Reintentar una escritura es seguro

**Historia.** A envía `upsert(v7, request_id=r1)` y la conexión se corta antes de la respuesta,
o recibe 504 (o un 503 tras caer el líder). No sabe si se aplicó. Reintenta con el **mismo** `request_id`, en el mismo gateway o
en otro (el SDK lo hace solo). Si la primera llegó a aplicarse, recibe exactamente el mismo
resultado y el mismo token; si no, se aplica ahora. En ningún caso se aplica dos veces.

**Nunca observará** dos aplicaciones de `r1` (dos posiciones distintas en la historia del
shard), ni que un reintento tardío pise una escritura posterior de `v7`. Reusar `r1` sobre `v7`
con otro contenido devuelve `idempotency_conflict` (409).

**Por qué.** La tabla de deduplicación (`id`, `request_id`) → resultado forma parte del estado
replicado del shard: se aplica desde el log, así que sobrevive a reinicios y a cambios de líder
(D07, §3.5).

**Evidencia.**
- `tests/unit/native/test_gateway_failover.py::test_a_write_whose_answer_is_lost_is_applied_once`:
  el gateway aplica la escritura y la respuesta se pierde; el reintento en otro gateway recibe el
  mismo token y el shard la aplica una sola vez.
- `tests/unit/core/test_shard_core.py::test_duplicate_in_log_is_a_deterministic_noop`.
- `experiments/history_checker.py` (`duplicate_applied`).

### G3. Vector y metadatos de una escritura se ven siempre juntos

**Historia.** Dos clientes escriben `v7` muchas veces y a la vez, con el número de versión en el
primer componente del vector y en `metadata.ver`. Cualquier lectura devuelve un vector y unos
metadatos de la **misma** escritura.

**Nunca observará** el vector de una versión con los metadatos de otra.

**Por qué.** Cada escritura es una sola entrada del log, y la máquina de estados del shard la
aplica entera, en un único hilo, antes de atender la siguiente lectura (§3.5).

**Evidencia.**
- Experimento E3 de la Fase 1: 2000 lecturas concurrentes con escrituras, **0 mezclas**
  (`experiments/results/f1/f1-e3/report.md`, comprobado con `experiments/e3_checker.py`).
- `tests/unit/native/node/test_replica_runtime.py::test_concurrent_reads_never_see_vector_and_metadata_of_different_versions`:
  lecturas concurrentes con escrituras sobre la réplica de la Fase 2, nunca una mezcla.
- E3 contra la Fase 2 en el Compose, con el mismo checker: 2000 lecturas, **0 mezclas**
  (`experiments/results/f2/f2-e3/`).

### G4. Cada shard tiene una sola historia, y para un id gana la última escritura

**Historia.** A y B escriben `v7` casi a la vez y reciben tokens del mismo shard, `seq` 1050 y
1051. Toda lectura posterior que refleje las dos devuelve la de 1051. Un `insert` y un `delete`
concurrentes sobre el mismo id se deciden en ese mismo orden, igual en las 5 réplicas.

**Nunca observará** dos escrituras distintas confirmadas en la misma posición de un shard, ni
dos réplicas que apliquen la misma posición de forma diferente.

**Por qué.** El orden lo fija el log de Raft de cada shard: un líder por término, y una entrada
comprometida nunca cambia (§3.4).

**Evidencia.**
- `tests/unit/native/raft/test_fuzz.py`: simulación aleatoria con el comprobador de invariantes
  (`tests/unit/native/raft/invariants.py`: un líder por término, logs coincidentes, completitud
  del líder y aplicación idéntica) en cada paso; 500 semillas con `make test-raft-long`.
- `experiments/history_checker.py` (`token_collision`: dos escrituras con el mismo token).

### G5–G7. Cada lectura ve tanto como pidió

El cliente elige en cada lectura (`get` o `search`) qué frescura necesita.

**`eventual` (G5).** B busca con `eventual` justo después de que A confirme `v7`. Puede ver `v7`
o no verlo todavía, pero lo que ve es un estado que existió en cada shard: un prefijo de su
historia confirmada. **Nunca** ve una versión que nadie escribió ni una escritura que no llegó a
confirmarse y luego se descartó.

**`read_your_writes` (G6).** A confirma `v7` (token `{3, 1042}`) y luego busca con
`read_your_writes` pasando sus tokens (el SDK los guarda solo). El shard 3 responde desde un
estado que **incluye** la posición 1042, o aparece en `missing_shards` con motivo `stale`.
**Nunca** responde, sin decirlo, desde un estado anterior a la escritura de A.

**`strong` (G7).** B busca con `strong`. Para cada shard, el resultado incluye **todo** lo que
cualquier cliente tenía confirmado antes de que la búsqueda empezara. Si el shard no puede
garantizarlo (por ejemplo, su líder quedó aislado en una partición), aparece como faltante o la
búsqueda devuelve 503, pero **nunca** devuelve datos atrasados.

**Por qué.** `read_your_writes` exige que la réplica haya aplicado hasta el token, y si no, la
petición se redirige al líder sin esperar (§3.2, §3.5). `strong` pasa por el líder, que antes de
leer confirma con una mayoría que sigue siéndolo (*read index*, §3.4).

**Evidencia.**
- `tests/unit/native/node/test_replica_reads.py`: los tres niveles en una réplica, incluido
  `test_read_your_writes_on_a_lagging_replica_is_stale_at_once` y
  `test_strong_read_on_an_isolated_leader_never_returns_data`.
- `tests/unit/native/raft/test_read_index.py::test_stale_leader_never_serves_a_strong_read`.
- `tests/unit/coordinator/test_scatter_gather.py::test_read_your_writes_redirects_stale_backup_to_primary`.
- `experiments/history_checker.py` (`stale_strong_read`, `read_your_writes`, `resurrection`,
  `phantom`): cada lectura por id de un experimento se empareja con la escritura que vio.
- **Con el fallo activo**, en el Compose (RJ-14, `experiments/results/f2/rj14-reads/`): lecturas en los
  tres niveles mientras faltan el nodo líder, dos nodos o la conexión 2|3; 2 653 respondidas, 0
  violaciones. Por la minoría de la partición, `eventual` sigue respondiendo con una versión atrasada, y
  `strong` y `read_your_writes` dan 503 en vez de esa versión (detalle en §5.4).

### G8. Una búsqueda responde dentro de su plazo, y si le falta un shard lo dice

**Historia.** B busca con `deadline_ms = 300` mientras un shard no responde. Recibe la respuesta
en menos de 300 + 100 ms, medidos en el cliente, con `partial: true`, `coverage < 1` y el shard
en `missing_shards` con su motivo (`unreachable`, `unserved` o `stale`). Si pide
`allow_partial: false`, recibe 503.

**Nunca observará** un resultado incompleto sin marcar, ni una espera sin límite. Si no responde
ningún shard, recibe `results: []` con `partial: true` y `coverage: 0`, no una lista vacía sin
marcar.

**Por qué.** Cada consulta a un shard tiene plazo, y el gateway responde con lo que tiene cuando
este vence (§3.2).

**Evidencia.**
- `tests/contract/test_http_contract.py::test_partial_search_is_explicit_when_faults_are_prepared`
  y `::test_search_without_partial_results_returns_unavailable_when_faults_are_prepared`, sin
  cambios desde la Fase 1.
- `deadline_check` del harness: 0 búsquedas por encima de 300 + 100 ms en la campaña de la Fase 1
  (`experiments/results/f1/`) y, en la Fase 2, en todas las ejecuciones de pares, recuperación y
  partición (RJ-05…RJ-07), con un nodo lento para el resto del clúster (`netem` con
  `scope=cluster`, `rj12-netem-cluster/`) y con un 5 % de pérdida en lo que sale de un nodo
  (`f2-f4-loss5/`).
- **Condición** (§1.6): el tramo cliente → gateway sano y el anfitrión sin saturar. Fuera de ella
  hay búsquedas que llegan tarde, y se declaran: con `netem` sobre todo el tráfico de un nodo,
  23 por su propio gateway, cuya respuesta sale con +200 ms (`f2-rj12-netem-all`); con un
  proceso congelado y el anfitrión saturado (Docker Desktop), hasta 906 (`f2-rj12-proc-pause`);
  con dos nodos congelados, 4, de clientes que esperaban a un gateway congelado
  (`f2-pause-pair`); y cuando el firmware de la máquina la congeló unos segundos, búsquedas con
  cobertura 0 por todos los gateways a la vez (ejecuciones repetidas, §5.2).

### G9. Con cobertura completa, el top-k es exacto y determinista

**Historia.** B busca con `coverage = 1`. Recibe exactamente los k vectores más cercanos del
estado que observó, ordenados por (`distance`, `id`). Si repite la búsqueda sobre el mismo
estado, en otra réplica o después de un reinicio, obtiene los mismos ids y las mismas distancias,
bit a bit.

**Por qué.** Cada shard hace una búsqueda exacta, sin aproximación, y calcula las distancias en
el mismo orden sea cual sea la posición del vector en memoria. El gateway fusiona los top-k
locales con el mismo desempate (§3.2, §3.5).

**Evidencia.**
- `tests/unit/core/test_vector_store.py::test_bit_identical_distances_regardless_of_insertion_order`
  y `::test_ties_broken_by_id_including_at_cutoff`.
- `tests/unit/core/test_merge.py::test_tie_broken_by_id`.

### Disponibilidad ante dos fallos

**Historia.** Durante una carga continua caen dos componentes cualesquiera. Las búsquedas `eventual`
(el nivel por defecto) siguen con `coverage = 1`, porque cada shard conserva al menos 3 réplicas; en
una `strong`, un shard sin líder falta, marcado, hasta que hay líder nuevo. Si uno de los caídos lideraba
un shard, las escrituras de **ese** shard devuelven 503 durante una ventana acotada (`T_FAILOVER`
≤ 10 s) y después se aceptan; las de los otros shards no se interrumpen. Si cae un gateway, el
SDK reintenta en otro. Cuando el componente vuelve, se pone al día solo.

**Partición.** Si la red separa los nodos en un grupo de 3 y otro de 2, el lado de 3 sigue
escribiendo y leyendo con todos los niveles. El lado de 2 no confirma ninguna escritura y solo
sirve lecturas `eventual`. Al reunirse, lo que el lado de 2 no confirmó se descarta y todo
converge a la historia del lado de 3.

**Evidencia:** §5 (argumento por clases de pares y trazas), `make test-native` (§1.6) y el
failover entre gateways de `tests/unit/native/test_gateway_failover.py`.

## 1.4 Lo que el sistema no garantiza

- **Snapshot global entre shards (G10).** Una búsqueda consulta cada shard por separado y en
  momentos ligeramente distintos. Si A confirma `v7` (shard 3) y después `v9` (shard 5), una
  búsqueda `eventual` puede ver `v9` y no `v7`. Con `strong`, cada shard por separado incluye todo
  lo confirmado antes de empezar, pero no se garantiza un corte coherente entre shards.
- **Transacciones entre ids.** Un lote no es atómico: cada elemento tiene su propio resultado y
  su propio token, y puede confirmarse uno y fallar otro.
- **Lecturas monótonas con `eventual`.** Dos lecturas `eventual` seguidas del mismo cliente
  pueden atender réplicas distintas, y la segunda puede ver un estado más antiguo. Quien lo
  necesite usa `read_your_writes` o `strong`.
- **Más de dos fallos simultáneos.** Si un shard pierde 3 de sus 5 réplicas, deja de aceptar
  escrituras y lecturas `strong` hasta que vuelva una (devuelve 503). Lo ya confirmado no se
  pierde mientras los discos de las réplicas sigan intactos, pero la disponibilidad no se promete.
- **Pérdida de disco.** Una réplica con el log corrupto no arranca y cuenta como un fallo. Si se
  pierden los discos de una mayoría de réplicas de un shard, lo confirmado en ese shard puede
  perderse.
- **Componentes bizantinos** (que mienten o se comportan de forma arbitraria) y atacantes dentro
  de la máquina o de la red interna (§1.5).
- **Exactamente una vez sin la ayuda del cliente.** Si un cliente reintenta con un `request_id`
  nuevo, para el sistema es otra escritura. El SDK nunca lo hace.
- **Conocer el resultado de una escritura sin reintentar.** Tras un 504 o un corte, el resultado
  queda desconocido hasta que el cliente reintenta (G2).
- **Latencia bajo sobrecarga.** Por encima de la capacidad, el sistema rechaza (429) o marca
  resultados parciales dentro del plazo, en lugar de encolar sin límite.
- **Cambiar el número de nodos o de shards en caliente.** La configuración es estática (D11): no
  hay rebalanceo ni altas y bajas de nodos.

## 1.5 Modelo de fallos y de confianza

**Fallos que el diseño tolera:**
- **Parada y recuperación** (crash-recovery) de cualquier proceso o nodo, con **disco estable**:
  lo que se guardó con `fsync` sigue ahí al volver. Un nodo que cae pierde sus dos procesos.
- **Red no fiable:** mensajes perdidos, retrasados o reordenados, y particiones. Los canales son
  TCP (HTTP y gRPC) con plazos en cada llamada; un componente que no responde solo se puede
  **sospechar** por timeout, nunca distinguir con certeza de uno lento. Medido con un 5 % de
  pérdida en todo lo que sale de un nodo hacia el resto del clúster: ninguna elección, ningún
  parcial, 0 violaciones, y el p99 de las operaciones pasa de 72 a 102 ms mientras dura
  (`experiments/results/f2/f2-f4-loss5/`, registro en `experiments/results/f2/review-final/`).
- **Tiempos asíncronos.** La corrección no depende de ningún plazo: los timeouts solo deciden
  cuándo reintentar, sospechar o convocar una elección. El sistema avanza cuando la red y los
  procesos se comportan "a tiempo" el tiempo suficiente.
- **Relojes no sincronizados.** El orden lo dan los términos y los `seq` de cada shard, nunca la
  hora. Cada proceso usa su reloj monotónico solo para plazos; el de pared solo hace legibles los
  logs.

**Hasta dónde:** cualquier par de componentes a la vez (dos procesos, dos nodos, o un proceso y
otro nodo). Con 5 réplicas por shard, la mayoría es 3 y quedan como mínimo 3 vivas (§5.1).

**Supuestos declarados:**
- Los 5 nodos son contenedores en **una misma máquina**: simulan dominios de fallo, pero
  comparten núcleo, CPU y disco físico. La caída de la máquina entera queda fuera del modelo, y
  la CPU compartida afecta a los tiempos medidos. La máquina de las medidas (un portátil) llegó
  a congelarse unos segundos por su firmware: esas ejecuciones se reconocen (parciales con
  cobertura 0 por todos los gateways a la vez) y se repiten (§5.2).
- Los componentes no son bizantinos: pueden parar o callar, no mentir.

**Modelo de confianza:**

| Aspecto | Decisión |
|---|---|
| Activos | Los vectores y sus metadatos. |
| Principales | Clientes con API key, con permisos de lectura y/o escritura por colección; claves de administración, que leen `/v1/admin/status` (y solo eso, salvo que se les den también permisos de colección). |
| Frontera de confianza | Entre el cliente y el gateway. La red interna entre nodos se supone confiable. |
| Controles | Autenticación por API key (en la configuración solo se guarda su `sha256`); permisos por colección comprobados en el servidor, nunca con un filtro enviado por el cliente; límites de entrada (dimensión, `k`, metadatos, lote, complejidad del filtro); límite de peticiones por clave; el `request_id` hace que repetir una escritura autenticada no tenga un segundo efecto; los logs nunca llevan credenciales ni vectores completos (D16). |
| Fuera de alcance | Atacantes dentro de la máquina o de la red interna; componentes bizantinos. |

**Debilidades conocidas, aceptadas para este despliegue:**
- La API usa **HTTP sin TLS**: las API keys viajan en claro. Es aceptable solo porque los
  gateways se publican en `127.0.0.1`. Fuera de una máquina de laboratorio haría falta TLS.
- El canal gRPC interno **no se autentica**: quien alcance la red interna puede hablar con los
  nodos. Es la consecuencia del supuesto de red interna confiable.
- Los ganchos de fallos del servicio `Admin` (retrasos inyectados) están **activados** en la
  configuración desplegada (`fault_injection.enabled`), porque los usa la campaña de
  experimentos. Fuera de ella deben desactivarse.

## 1.6 Safety frente a liveness

**Safety** son las afirmaciones que se cumplen **siempre**, falle lo que falle: si se rompen, es
un error. **Liveness** son las que se cumplen **si hay suficientes componentes vivos y
conectados**. El **rendimiento** son objetivos medidos.

| Afirmación | Tipo | Condición | Evidencia |
|---|---|---|---|
| Una escritura confirmada no se pierde (G1) | Safety | Discos intactos de al menos una réplica de cada mayoría (siempre con ≤ 2 fallos) | `make test-native` (`kill -9` del líder); `test_file_store.py`; `history_checker` (`lost_write`) |
| Un solo líder por término; la minoría de una partición no confirma nada | Safety | Siempre | `test_fuzz.py` con `invariants.py`; `test_five_processes.py::test_partition_2_3_minority_commits_nothing_and_the_heal_converges` |
| Reintentar con el mismo `request_id` no aplica dos veces (G2) | Safety | Siempre | `test_gateway_failover.py`; `test_shard_core.py`; `history_checker` (`duplicate_applied`) |
| Vector y metadatos de la misma escritura (G3) | Safety | Siempre | E3 de la Fase 1 y contra la Fase 2 (0 mezclas en las dos; `f2-e3`); `e3_checker.py`; `test_replica_runtime.py` |
| Una sola historia por shard (G4) | Safety | Siempre | `invariants.py`; `history_checker` (`token_collision`) |
| Cada lectura ve tanto como pidió, o lo declara (G5–G7) | Safety | Siempre | `test_replica_reads.py`; `test_read_index.py`; `history_checker`, también con el fallo activo (RJ-14, `rj14-reads/`) |
| Un resultado incompleto siempre va marcado (G8) | Safety | Siempre | Suite de contrato, `-m faults` |
| Top-k exacto y determinista (G9) | Safety | Con `coverage = 1` | `test_vector_store.py`; `test_merge.py` |
| La búsqueda responde dentro de `deadline_ms` + 100 ms (G8) | Liveness acotada | Cliente en la misma máquina; tramo cliente → gateway sano; anfitrión sin saturar | `deadline_check`: 0 violaciones en la Fase 1 y en las ejecuciones de RJ-05…RJ-07, `rj12-netem-cluster` y `f2-f4-loss5`; las excepciones fuera de la condición, en G8 |
| Las búsquedas `eventual` tienen cobertura completa | Liveness | ≤ 2 fallos | §5.1; `make test-native` |
| Las escrituras se aceptan tras una ventana acotada | Liveness | ≤ 2 fallos; ventana `T_FAILOVER` ≤ 10 s solo en los shards cuyo líder cayó | §3.4; `make test-native` (`test_kill_9_of_a_leader_elects_another_and_loses_no_confirmed_write` mide el failover) |
| Un cliente sigue teniendo punto de entrada | Liveness | ≤ 2 gateways caídos | `test_gateway_failover.py`; `test_client_failover.py` |
| Un componente que vuelve se pone al día solo | Liveness | Su disco intacto | `test_five_processes.py::test_a_restarted_node_recovers_from_disk_catches_up_and_gets_ready`; §3.5 |
| El lado de 3 de una partición sigue escribiendo; el de 2 solo sirve `eventual` | Liveness | Partición 3 \| 2 | `test_five_processes.py::test_partition_2_3_minority_commits_nothing_and_the_heal_converges`; campaña (§5) |
| Escritura: p99 49 ms con 8 clientes (984 escrituras/s) en local; en el Compose, p99 93 ms con 178 escrituras/s y 121 búsquedas/s a la vez durante 10 min | Rendimiento | 100 000 vectores de dimensión 128 (local) o 5 000 (Compose), `fsync` | `make perf-native` (R-16, `experiments/results/f2/r16-perf/`); `experiments/rj04_calibration.sh` (RJ-04, `experiments/results/f2/rj04-calibration/`) |
| Búsqueda: **hasta 25 búsquedas/s con p99 ≤ 200 ms y sin parciales** (medido: 27,4/s con p99 167 ms y 0 % parciales; 22/s con 99 escrituras/s a la vez durante 10 min, p99 182 ms y 3 parciales de 13 261). Por encima, parciales marcados dentro del plazo, sin elecciones ni escrituras perdidas (8 clientes: 27,5 respuestas/s, 74 % parciales, 0 fuera de plazo) | Rendimiento | Compose de 5 nodos, 100 000 vectores, k = 10; el límite es el índice exacto en Python (D12) | `experiments/rj04_calibration.sh` (RJ-04); R-16 en local |
| `T_FAILOVER` de un shard cuyo líder cae, visto por el cliente: 1,1–1,6 s si cae el proceso del líder; 1,1–1,8 s con dos fallos a la vez, también con dos nodos enteros, y 2,7 s en un shard con voto dividido; 1,9–2,1 s en una partición 2\|3; 2,6–7,8 s con dos nodos congelados (`docker pause`), por los plazos con que el cliente descarta lo congelado (techo declarado: 10 s) | Rendimiento | Tiempos de §2.1 (RJ-04) | R-15 (local), RJ-01 (`experiments/results/f2/f2-rj01-kill9/`), RJ-05/RJ-07 (`experiments/results/f2/rj05-07-summary/`) y la pausa (`experiments/results/f2/review-final/`) |
| Un nodo reiniciado con 132 000 entradas está listo en 2,5 s; en el Compose, con 100 000 vectores, en 2,4 s, y tras 10 s caído con 5 000, en 1,6–2,1 s | Rendimiento | Ídem que la escritura | `make perf-native` (R-16); RJ-06 (`rj05-07-summary/`); clase E (`review-final/`) |
| Con un 5 % de pérdida en lo que sale de un nodo: 0 elecciones, 0 parciales, p99 de 72 a 102 ms | Rendimiento | `netem` con `scope=cluster`, 10 s | `experiments/results/f2/f2-f4-loss5/` |
| 0 elecciones con carga sostenida sin fallos (la campaña: 121 búsquedas/s y 178 escrituras/s; o la capacidad de búsqueda con 100 000 vectores), 10 min cada una | Rendimiento | Compose, tiempos de §2.1 | `experiments/rj04_calibration.sh` (RJ-04) |

## 1.7 Las preguntas del enunciado, y dónde se responden

| Pregunta | Respuesta corta | Detalle |
|---|---|---|
| ¿Qué estado existe y qué nodos lo poseen o replican? | Por shard: el log de Raft, y lo que se deriva de él (vectores, metadatos y tabla de deduplicación). Cada nodo tiene una copia de los 8 shards; la autoridad es el grupo de 5, nunca un nodo | §3.4–§3.6 |
| ¿Cuándo se reconoce una operación como completada y durable? | Al responder 2xx: la escritura está en el disco, con `fsync`, de 3 de las 5 réplicas | G1 (§1.3), §3.6 |
| ¿Qué operaciones son seguras de reintentar y cómo se suprimen los duplicados? | Las lecturas, siempre; las escrituras, con el mismo `request_id`: la tabla de deduplicación forma parte del estado replicado | G2 (§1.3), §3.5 |
| ¿Cómo se descubren los miembros y los puntos de entrada? | Lista estática e idéntica en todos; el líder de cada shard se aprende con `Status` y con las pistas `not_leader` | §3.7, §3.2 |
| ¿Qué ocurre durante el fallo de un único nodo? | Cada shard conserva 4 réplicas y quedan 4 gateways, así que el sistema aún tolera otro fallo. Las búsquedas `eventual` siguen completas. Si el nodo no lideraba ningún shard, tampoco espera ninguna escritura; si lideraba alguno, solo las de esos shards dan 503 hasta que hay líder nuevo (entre 1 y 2 s). El SDK cambia de gateway solo. Al volver, el nodo lee su log, se pone al día y no sirve lecturas hasta estar listo | §5.1; medido en `experiments/results/f2/rj14-reads/` (`leader`) y en RJ-06 |
| ¿Qué ocurre durante una partición, y qué cambia al repararla? | Solo escribe el lado con mayoría; el otro sirve `eventual`, atrasado. Al reparar, lo que ese lado no confirmó se trunca y todo converge | §1.3, §5.2 (clase P) |
| ¿Qué es seguridad y qué es disponibilidad o rendimiento? | Una tabla con el tipo, la condición y la evidencia de cada afirmación | §1.6 |
| ¿Qué evidencia usará la Fase 3 para demostrar, limitar o falsar estas afirmaciones? | Una campaña con un catálogo de escenarios (los comunes del curso y los propios: dos fallos por clase, shard no disponible, recall frente a cobertura). Cada uno lleva su predicción, con el resultado que la refutaría, versionada antes de ejecutarlo; un solo contraejemplo del checker refuta una garantía de seguridad | [`../PLAN_FASE3.md`](../PLAN_FASE3.md); [`../fase3_verificacion/05_predicciones_linea_r.md`](../fase3_verificacion/05_predicciones_linea_r.md) |
