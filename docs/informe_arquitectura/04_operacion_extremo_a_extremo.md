# 4. Operación de extremo a extremo

Se sigue una petición propia del proyecto desde el cliente hasta el resultado, con los
**mensajes**, las **decisiones** y los **cambios de estado** de cada paso. Son dos operaciones
encadenadas que ejercitan lo distintivo del sistema:
1. un `upsert` de un vector, que devuelve el token `{shard, seq}`;
2. una búsqueda `read_your_writes` con ese token y un filtro de metadatos.

La traza de §4.3 es **real**: el Compose de 5 nodos con el nodo Raft real, `DVS_LOG_LEVEL=DEBUG`
y volúmenes nuevos (`experiments/rj08_trace.sh`; evidencia en
`experiments/results/f2/f2-rj08-trace/`). En esa ejecución el líder del shard 3 era `n4` y el
cliente habló con el gateway de `n1`.

**Punto de partida.** El cliente es el SDK de referencia. Normalmente lleva la lista de los 5
gateways (D15); en la traza se le dio solo el de `n1`, para que todo pase por el mismo. El
gateway de `n1` conoce el líder de cada shard por su sondeo de `Status` (cada 0,5 s desde la
calibración de RJ-04; cada segundo cuando se tomó esta traza) y por las pistas `not_leader` (D11). Los 5 procesos de almacenamiento tienen una réplica de cada uno de los
8 shards (A1); la del shard 3 en `n4` es la líder del término 1.

## 4.1 Escritura: `upsert` de `trace-0`

| Paso | Dónde | Mensaje (de → a) | Decisión | Cambio de estado | Log |
|---|---|---|---|---|---|
| 1 | Cliente (SDK) | genera `request_id` (UUID); `PUT /v1/collections/demo/vectors/trace-0` → gateway `n1` | A qué gateway: el siguiente de la lista, por turno, que no esté en sospecha (`FailoverPolicy`, J-12) | Ninguno | Historia del SDK (al responder) |
| 2 | Gateway `n1`, API (`api/app.py`) | — | Forma del cuerpo (400) → API key (401) → colección (404) → permiso de escritura (403) → tasa (429) → valores: dimensión 128, floats finitos, metadatos dentro de límites (400) → admisión (429), en el orden del contrato §2 | Ocupa un hueco del semáforo de escrituras | — |
| 3 | Gateway, coordinador (`coordinator/writes.py`) | — | `shard = blake2b("demo", "trace-0") mod 8 = 3` (D01); líder conocido de `s3`: `n4` | — | — |
| 4 | Gateway → storage `n4` | gRPC `ShardNode.Write{shard 3, ops [WriteOp upsert], timeout_ms 2000}` (A3; vector en bytes `<f4`) | Plazo de la llamada = plazo de escritura, 2 s | — | — |
| 5 | Réplica `s3/n4`, hilo del *driver* (`replica._accept_writes`) | — | ¿Es líder y está lista? Sí. ¿Op de este shard y colección conocida? Sí. ¿`(demo, trace-0, request_id)` ya aplicada o en vuelo? No (D07). ¿Menos de `max_uncommitted` sin comprometer? Sí | `raft.propose`: entrada nueva en el log en memoria, **índice 13, término 1**; la petición queda en la tabla "en vuelo" | — |
| 6 | Réplica `s3/n4`, hilo de disco (`replica._persist`) | — | El `Ready` del núcleo trae la entrada y los `AppendEntries` que dependen de ella: primero se persiste, luego se envía (`replica._persist`; tests `test_replication.py::test_leader_counts_its_own_copy_only_after_persisting_it` y `test_replica_writes.py::test_vote_reply_is_sent_only_after_the_vote_is_persisted`) | `FileLogStore.append` + `fsync` de la entrada 13 en `/data/s3/raft.log` | — |
| 7 | `n4` → `n1, n2, n3, n5` | gRPC `Raft.AppendEntries{term 1, prev 12/1, entries [13], leader_commit 12}` | — | — | — |
| 8 | Cada seguidor `s3/nX` | `AppendReply{success, match_index 13}` → `n4`, **después** de su `fsync` | Término ≥ el suyo y `prev_log_index/term` coincide (Log Matching): acepta | Entrada 13 en su log y en su disco; su `commitIndex` sigue en 12 | — |
| 9 | Réplica `s3/n4` | — | `matchIndex` de la mayoría ≥ 13 (3 de 5 contando su propia copia, ya persistida) y la entrada es del término actual (Figura 8) | `commitIndex = 13` | — |
| 10 | Réplica `s3/n4`, hilo de máquina de estados (`replica._apply`) | — | Aplicar en orden estricto, una a una (D12) | `ShardCore`: vector + metadatos de `trace-0` con versión 13, entrada de dedup `request_id → resultado`, `applied_seq = 13` | `write.committed` (`seq 13`, `term 1`, `request_id`) |
| 11 | `n4` → gateway → cliente | `WriteReply{ok, outcomes [WriteResult{ok, shard 3, seq 13, created}]}` → HTTP 200 `{"id": "trace-0", "token": {"shard": 3, "seq": 13}, "created": true}` | — | Libera el hueco de admisión | `write.done` en el gateway |
| 12 | Seguidores, en el siguiente latido (≤ 100 ms) | `AppendEntries{leader_commit 13}` | — | Cada seguidor compromete y aplica la 13: `applied_seq = 13` | — |

**Lo que ve el cliente:** un 200 con el token `{shard 3, seq 13}` a los 8,5 ms. Ese token significa
que la escritura es la posición 13 de la historia del shard 3 y que está en el disco de al menos 3
de las 5 réplicas. Si la respuesta se hubiera perdido, el SDK reintentaría con el mismo
`request_id` (en otro gateway si este no contesta) y la réplica devolvería el resultado guardado
sin reaplicarla (G2). Si el líder hubiera caído entre los pasos 5 y 9, el cliente vería 503 o 504
(resultado desconocido) y reintentaría igual.

## 4.2 Búsqueda `read_your_writes` con filtro

| Paso | Dónde | Mensaje | Decisión | Cambio de estado | Log |
|---|---|---|---|---|---|
| 1 | Cliente (SDK) | `POST /v1/collections/demo/search{vector, k 5, filter {lang: es, price ≤ 100}, consistency read_your_writes, tokens}` → gateway `n1` | Tokens: el de `trace-0` más los que el SDK guarda de su sesión (el mayor `seq` por shard de sus escrituras anteriores), así que **cada** shard lleva su `min_seq` | — | — |
| 2 | Gateway, API | — | Las mismas comprobaciones que en 4.1 (permiso de lectura). Filtro parseado y validado (≤ 16 cláusulas). Asigna `query_id = q-56769c287147` y plazo 300 ms | Hueco del semáforo de búsquedas | — |
| 3 | Gateway, coordinador (`coordinator/scatter_gather.py`) | 8 llamadas gRPC `ShardNode.Search{query_id, shard, min_seq, filter_json, consistency}` **en paralelo**, una por shard (D02) | Réplica de cada shard: la siguiente del turno rotatorio del shard que no esté en sospecha. Intento de 120 ms antes de un *hedge* (D09) | — | — |
| 4 | Cada réplica | — | ¿Lista? ¿`applied_seq ≥ min_seq`? Si no, `stale` **sin esperar** (D08: esperar en el hilo de la réplica bloquearía justo la aplicación que espera) | — | `read.served` (DEBUG) con `min_seq`, `applied_seq` y `status` |
| 5 | Réplica `s3/n1` | `SearchReply{stale, applied_seq 12}` | 12 < 13: la escritura de `trace-0` no ha llegado a esta réplica (el latido que le trae el `commitIndex` 13 aún no ha llegado, paso 12 de 4.1) | — | `read.served status=stale` |
| 6 | Gateway | `ShardNode.Search` al líder `s3/n4` | `stale` → redirigir al líder del shard, dentro del mismo plazo | — | `search.stale_redirect` (`replica s3/n1`, `applied_seq 12`, `primary s3/n4`) |
| 7 | Réplicas que responden `ok` | `SearchReply{ok, applied_seq, hits}` | Pre-filtrado dentro del shard (D03) y top-k local exacto con distancias deterministas (D04), en el hilo de máquina de estados: ve un estado completo, nunca un vector con metadatos de otra versión (D12, G3) | — | `read.served status=ok`, `hits` |
| 8 | Gateway | — | Fusión de los 8 top-k por `(distancia, id)` (D02); cobertura 8/8 | — | `search.done` (`redirects 1`, por shard réplica/estado/`applied_seq`) |
| 9 | Gateway → cliente | HTTP 200 `{query_id, results, partial false, coverage 1.0, missing_shards [], shards {...}}` | — | Libera el hueco de admisión | — |

**Lo que ve el cliente:** a los 11 ms, `trace-0` en primer lugar (distancia 0, es su propio
vector), los 4 siguientes que cumplen el filtro, `partial = false` y, en `shards`, que el shard 3
lo respondió `s3/n4` con `applied_seq = 13`. Eso es G6: cada shard con token respondió desde un
estado que lo incluye. Si ninguna réplica del shard 3 hubiera alcanzado el token antes del plazo,
el shard 3 aparecería en `missing_shards` con motivo `stale` y `partial = true`: nunca un
resultado incompleto sin marcar.

## 4.3 Traza real

Todas las líneas de los logs JSON de la ejecución con el `request_id` de la escritura o el
`query_id` de la búsqueda, ordenadas por `mono` (los contenedores comparten el reloj monotónico
del anfitrión). Δt en ms desde la primera línea. Fichero completo:
`experiments/results/f2/f2-rj08-trace/trace.jsonl`.

| Δt (ms) | Proceso | Evento | Campos relevantes |
|---:|---|---|---|
| 0,0 | storage-n4 | `write.committed` | `s3/n4`, leader, term 1, **seq 13**, applied 13, `request_id d87a…` |
| 0,6 | gateway-n1 | `write.done` | upsert, ok, `request_id d87a…` |
| 7,9 | storage-n1 | `read.served` | `s0/n1`, min_seq 6, applied 6, ok, 3 hits, filtrada |
| 8,2 | storage-n1 | `read.served` | `s1/n1`, min_seq 7, applied 7, ok, 3 hits |
| 8,5 | storage-n1 | `read.served` | `s2/n1`, min_seq 5, applied 5, ok, 2 hits |
| 8,8 | storage-n1 | `read.served` | `s3/n1`, follower, **min_seq 13, applied 12, stale** (0,006 ms: no calcula nada) |
| 9,1 | gateway-n1 | `search.stale_redirect` | shard 3, réplica `s3/n1`, applied 12 → `s3/n4` |
| 9,6 | storage-n1 | `read.served` | `s4/n1`, min_seq 5, applied 5, ok, 2 hits |
| 10,2 | storage-n1 | `read.served` | `s5/n1`, min_seq 6, applied 6, ok, 1 hit |
| 10,7 | storage-n4 | `read.served` | `s3/n4`, leader, **min_seq 13, applied 13, ok**, 3 hits |
| 11,1 | storage-n1 | `read.served` | `s6/n1`, min_seq 4, applied 4, ok, 1 hit |
| 11,5 | storage-n1 | `read.served` | `s7/n1`, min_seq 3, applied 3, ok, 0 hits |
| 11,9 | gateway-n1 | `search.done` | read_your_writes, partial false, coverage 1, hedges 0, **redirects 1**, `shards {3: [s3/n4, ok, 13], …}` |

**Cómo se lee.**
- La escritura y la búsqueda se enlazan por el **token**: la escritura quedó en `seq 13` del
  shard 3 (`write.committed`) y la búsqueda exige `min_seq 13` en ese shard. El orden lo dan el
  término y el índice del shard, no las horas: `mono` solo sirve para leer la tabla.
- La línea a 8,8 ms es la decisión central de `read_your_writes`: la réplica seguidora iba un
  paso por detrás (12 < 13), porque el latido con el `commitIndex` 13 aún no le había llegado
  (paso 12 de 4.1), y respondió `stale` al instante. El gateway la redirigió al líder, que sí lo
  tenía. Sin el token, una búsqueda `eventual` habría podido no ver `trace-0` (G5).
- Los otros 7 shards se sirvieron desde las réplicas de `n1` (el turno rotatorio empieza por la
  primera réplica de cada shard), que ya cumplían su `min_seq`.
- El paso de replicación (4.1, pasos 6 a 9 y 12) no deja una línea por entrada: el log de Raft no
  registra cada `AppendEntries` normal, solo las transiciones (elecciones, renuncias, truncados;
  A8). Su evidencia es la posición `seq 13` comprometida y, en las pruebas, el checker de
  invariantes de Raft (`tests/unit/native/raft/invariants.py`).
- No aparece ningún vector ni el contenido del filtro (los logs nunca llevan vectores ni credenciales, §1.5); solo que la búsqueda iba
  filtrada.

**Reproducir:** `sg docker -c experiments/rj08_trace.sh` (~1 min). Hace 5 parejas
upsert + búsqueda y elige la primera cuya búsqueda se redirigió; las demás quedan en
`responses.json`.
