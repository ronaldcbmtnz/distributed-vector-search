# Traza real de RJ-08: upsert + búsqueda `read_your_writes` con filtro

- Escritura: `upsert` de `trace-0` con `request_id = d87aa49c-f64d-4053-a7d5-c6eec8c05b64` → token
  `{shard: 3, seq: 13}` (shard calculado: 3).
- Búsqueda: `query_id = q-56769c287147`, `consistency = read_your_writes`, `tokens = [{shard: 3, seq: 13}]`,
  filtro `{lang: es, price: {$lte: 100}}`, k = 5.
- Líneas: todas las de los logs JSON de la ejecución con ese `request_id` o ese `query_id`,
  ordenadas por `mono` (Δt en ms desde la primera).

| Δt (ms) | Proceso | Evento | Campos |
|---:|---|---|---|
|      0.0 | storage-n4 | `write.committed` | shard=3; replica_id=s3/n4; role=leader; term=1; seq=13; applied_seq=13 |
|      0.6 | gateway-n1 | `write.done` | status=ok; kind=upsert |
|      7.9 | storage-n1 | `read.served` | shard=0; replica_id=s0/n1; role=leader; term=1; consistency=read_your_writes; min_seq=6; applied_seq=6; status=ok; hits=3; filtered=True; latency_ms=2.18 |
|      8.2 | storage-n1 | `read.served` | shard=1; replica_id=s1/n1; role=follower; term=1; consistency=read_your_writes; min_seq=7; applied_seq=7; status=ok; hits=3; filtered=True; latency_ms=2.35 |
|      8.5 | storage-n1 | `read.served` | shard=2; replica_id=s2/n1; role=leader; term=1; consistency=read_your_writes; min_seq=5; applied_seq=5; status=ok; hits=2; filtered=True; latency_ms=1.66 |
|      8.8 | storage-n1 | `read.served` | shard=3; replica_id=s3/n1; role=follower; term=1; consistency=read_your_writes; min_seq=13; applied_seq=12; status=stale; filtered=True; latency_ms=0.006 |
|      9.1 | gateway-n1 | `search.stale_redirect` | shard=3; replica=s3/n1; applied_seq=12; primary=s3/n4 |
|      9.6 | storage-n1 | `read.served` | shard=4; replica_id=s4/n1; role=leader; term=1; consistency=read_your_writes; min_seq=5; applied_seq=5; status=ok; hits=2; filtered=True; latency_ms=0.388 |
|     10.2 | storage-n1 | `read.served` | shard=5; replica_id=s5/n1; role=leader; term=1; consistency=read_your_writes; min_seq=6; applied_seq=6; status=ok; hits=1; filtered=True; latency_ms=0.433 |
|     10.7 | storage-n4 | `read.served` | shard=3; replica_id=s3/n4; role=leader; term=1; consistency=read_your_writes; min_seq=13; applied_seq=13; status=ok; hits=3; filtered=True; latency_ms=0.766 |
|     11.1 | storage-n1 | `read.served` | shard=6; replica_id=s6/n1; role=follower; term=1; consistency=read_your_writes; min_seq=4; applied_seq=4; status=ok; hits=1; filtered=True; latency_ms=0.714 |
|     11.5 | storage-n1 | `read.served` | shard=7; replica_id=s7/n1; role=follower; term=1; consistency=read_your_writes; min_seq=3; applied_seq=3; status=ok; hits=0; filtered=True; latency_ms=0.176 |
|     11.9 | gateway-n1 | `search.done` | consistency=read_your_writes; partial=False; coverage=1; hedges=0; redirects=1; shards={0: [s0/n1, ok, 6], 1: [s1/n1, ok, 7], 2: [s2/n1, ok, 5], 3: [s3/n4, ok, 13], 4: [s4/n1, ok, 5], 5: [s5/n1, ok, 6], 6: [s6/n1, ok, 4], 7: [s7/n1, ok, 3]} |

## Respuesta HTTP de la búsqueda

`partial = False`, `coverage = 1.0`, `missing_shards = []`.

| Shard | Réplica | Estado | `applied_seq` |
|---|---|---|---|
| 0 | s0/n1 | ok | 6 |
| 1 | s1/n1 | ok | 7 |
| 2 | s2/n1 | ok | 5 |
| 3 | s3/n4 | ok | 13 |
| 4 | s4/n1 | ok | 5 |
| 5 | s5/n1 | ok | 6 |
| 6 | s6/n1 | ok | 4 |
| 7 | s7/n1 | ok | 3 |

| id | distancia | metadatos |
|---|---|---|
| trace-0 | 0.0000 | {lang: es, price: 40} |
| seed-038 | 9.3558 | {lang: es, price: 94} |
| seed-024 | 9.3849 | {lang: es, price: 12} |
| seed-025 | 9.3927 | {lang: es, price: 54} |
| seed-016 | 9.3961 | {lang: es, price: 75} |
