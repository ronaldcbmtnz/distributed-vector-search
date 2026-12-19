# RJ-05, RJ-06 y RJ-07 — Dos fallos, recuperación y partición (Compose con el nodo real)

Doce ejecuciones de `experiments/runner_native.py`, cada una sobre un clúster nuevo con volúmenes
vacíos, lanzadas con `experiments/rj05_07.sh` (~45 min) y resumidas con
`experiments/rj_analysis.py` (`pairs.md`/`pairs.json`, `recovery.json`, `partition.json`). Cada
ejecución tiene su carpeta en `experiments/results/f2/f2-rj0*` (`report.md`, `run.json`, historias
y logs). Configuración: imagen `Dockerfile.offline`, S = 8, RF = 5, **tiempos calibrados en RJ-04**
(`deploy/native/config.native.yaml`; `experiments/results/f2/rj04-calibration/`), una sola
máquina de 16 núcleos para los 5 nodos y los clientes.

Historia de esta evidencia: las 12 ejecuciones se hicieron por primera vez antes de RJ-04 y se
repitieron dos veces, siempre completas: tras activar keepalive HTTP/2 en los canales gRPC
(resúmenes `*-before-keepalive.json`) y con la configuración calibrada de RJ-04 (los resúmenes de
la tanda anterior quedan como `*-before-rj04.*`). Lo que sigue es la tanda final.

## RJ-05 — Un par de fallos por clase (informe §5.2)

| Campo | Contenido |
|---|---|
| Workload | E1 mixto: 8 clientes del SDK (4 buscan, 4 escriben) repartidos entre los 5 gateways con failover, 5 000 vectores, 2 000 operaciones de cada tipo; una sonda de escritura por shard cada 0,2 s |
| Afirmación | Con 2 componentes caídos cualesquiera, las búsquedas siguen con cobertura completa (REQ-7.1), las escrituras vuelven tras una ventana acotada `T_FAILOVER` ≤ 10 s (REQ-7.2) y nada confirmado se pierde (REQ-7.3) |
| Predicción | Failover ≈ elección (~1 s) + sondeo del gateway (≤ 0,5 s) en los shards que pierden su líder, también en la clase E |
| Disparo | Dos fallos a la vez con el inyector de J-14 a los 2 s de carga, 10 s; luego recuperación y espera a un clúster sano |
| Evidencia | Checker de historias (G1–G7) con lectura `strong` final de cada id escrito, `durability_check`, failover por shard medido con la sonda, logs de Raft |

Resultado (`pairs.md`): **0 violaciones y 0 escrituras confirmadas perdidas en las 8**, y **todas las
búsquedas de la ventana con cobertura completa** (de 596 a 896 por ejecución, 0 parciales). Las
escrituras no confirmadas son 503 de la ventana de elección (reintentables; el checker las trata
como "pudo aplicarse") y aparecen solo cuando cae algún líder. En las 8, las elecciones son
exactamente una por shard que perdió su líder (más las 8 del arranque): ninguna de más.

| Clase | Pares | Shards sin líder | Failover de esos shards | Resto de shards |
|---|---|---|---|---|
| A. 2 gateways | `proc-kill` de los gateways de n2 y n4 | 0 | — | 0,08 s |
| B. gateway + storage | storage del líder de s1 + gateway de un seguidor de s1 | 3 | 1,1 s | 0,09 s |
| C. 2 storage sin líderes | storage de n2 y n3 (no lideraban nada) | 0 | — | 0,11 s |
| D. 2 storage con líderes | storage del líder y de un seguidor de s0 | 4 | 1,5 s | 0,23 s |
| E. 2 nodos | `docker kill` de n1 y n2; del líder y de un seguidor de s0 | 4 y 4 | 1,9 s y 1,6 s | 0,09 y 0,24 s |
| F. proceso + otro nodo | gateway de n1 + nodo n3; storage del líder de s1 + nodo de un seguidor | 0 y 4 | — y 1,4 s | 0,12 y 0,29 s |

La clase E ya no tarda el doble que la D: antes de RJ-04 el gateway aprendía el líder nuevo con
el sondeo (1 s) y además usaba una copia del mapa de shards con caducidad de 2 s
(`map_cache_ttl`), así que seguía escribiendo al líder muerto hasta ~3,7 s. Con el sondeo cada
0,5 s y sin copia, el failover de E es la elección más medio segundo como mucho.

## RJ-06 — Recuperación con 100 000 vectores (RNF-6)

| Campo | Contenido |
|---|---|
| Workload | E1 con 100 000 vectores cargados (unas 100 300 entradas de log por nodo), 4 clientes |
| Disparo | A los 5 s, `docker kill` del nodo que lideraba s0 durante 30 s (se pierde 30 s de escrituras); y, aparte, `kill -9` de su proceso storage (lo relanza el supervisor) |
| Afirmación | El componente vuelve solo, se pone al día y queda listo (REQ-7.4); nada confirmado se pierde |

| Ejecución | Entradas leídas del disco | Lectura del log | Réplicas listas (la más lenta) | Listo tras recuperar (runner) | Al final |
|---|---|---|---|---|---|
| `f2-rj06-node-kill` | 100 342 | 0,36 s | 8 de 8 en 2,3 s | 3,2 s (incluye `docker start`) | al día; checker 0 violaciones, 0 perdidas |
| `f2-rj06-proc-kill` | 100 302 | 0,29 s | 8 de 8 en 2,3 s | 0,2 s (el supervisor lo relanzó a los 1,1 s del `kill -9`) | al día; checker 0 violaciones, 0 perdidas |

Las búsquedas parciales de estas ejecuciones (también antes del fallo) son la saturación conocida
del índice exacto con 100 000 vectores y 4 clientes (RJ-04: la capacidad sin parciales es ~27
búsquedas/s), no efecto del fallo.

## RJ-07 — Partición 2|3, heal y líder zombi

| Campo | Contenido |
|---|---|
| Disparo | `partition:n1,n2\|n3,n4,n5` (A) y `partition:n4,n5\|n1,n2,n3` (B), iptables `DROP` en los dos sentidos, 15 s |
| Sonda | Durante la partición, `experiments/partition_probe.py` lee **por un gateway de la minoría** sin failover: `get` `strong` y `eventual` de los ids de la sonda de escritura y búsquedas `eventual` |
| Afirmación | La minoría no confirma nada (REQ-7.6) y sigue sirviendo `eventual` (C4-2); el líder aislado renuncia solo (C3-2) y nunca sirve una lectura `strong` atrasada (G7); al reparar, sus entradas sin confirmar se truncan y ninguna réplica aislada provoca una elección (C3-1) |

| Comprobación | A | B |
|---|---|---|
| Líderes aislados en la minoría | 7 shards | 4 shards |
| Renuncia por `check_quorum` | los 7, a 0,8–1,4 s | los 4, a 1,4–1,7 s |
| Líder nuevo en la mayoría (término 2) | a 0,9–1,1 s | a 0,9–1,6 s |
| Confirmaciones en la minoría | 0 | 0 |
| Elecciones de la minoría (solo pre-votos) | 0 (152 pre-votos) | 0 (153 pre-votos) |
| `strong` por la minoría | 152 de 152 → 503 | 144 de 144 → 503 |
| `eventual` por la minoría | 152 de 152 respondidas | 144 de 144 respondidas |
| Búsquedas por gateways de la minoría | 410 de 410 completas | 416 de 416 completas |
| Truncados tras el heal | 4, en < 0,5 s | 8, en < 0,8 s |
| Elecciones tras el heal | 0 | 0 |
| Checker / perdidas | 0 violaciones / 0 | 0 violaciones / 0 |
| Failover visto por el cliente | 1,8 s | 2,0 s |

En A, una escritura de la sonda que pasó por el gateway de n1 (minoría) se envió a +15,34 s y se
confirmó a +15,36 s, mientras el inyector quitaba las reglas contenedor a contenedor (el heal se
registra a +15,39 s): la confirmó el líder de la mayoría. `confirmed_by_minority_before_heal` = 0
y ningún nodo de la minoría registró `write.committed`.

## Antes y después

| Medida | Antes del keepalive | Antes de RJ-04 | Final |
|---|---|---|---|
| Failover de los shards sin líder, clase E | — | 3,5–3,7 s | **1,6–1,9 s** |
| Failover visto por el cliente en la partición | 6,9 / 7,5 s | 3,4 / 2,8 s | **1,8 / 2,0 s** |
| Último truncado tras el heal (A) | +11,1 s | +0,6 s | +0,4 s |
| Búsquedas por la minoría con cobertura completa | 678 de 719 | 845 de 845 | 826 de 826 |
| Nodo de RJ-06 listo tras recuperar | 11,9 s | 3,3 s | 3,2 s |
| Escrituras no confirmadas en la ventana, clase E | — | 115 y 119 | 38 y 31 |
| Ejecuciones de RJ-05 con alguna elección de más | — | 2 de 8 | 0 de 8 |

El keepalive se explica en `docs/PLAN_FASE2.md` (RJ-07): la conexión TCP sobrevivía a la
partición con `DROP` y TCP retransmitía tarde (`raft.peer_recovered` 11 s después del heal).

## Incertidumbre restante

- Una ejecución por par (dos en E y F); los tiempos dependen de qué réplica agota antes su
  temporizador y del reparto de líderes, que Raft no equilibra.
- Los 5 nodos y los clientes comparten una máquina.
- "Listo tras recuperar (runner)" es lo que ve `/v1/admin/status` de un gateway, que consulta los
  nodos en el momento: en `f2-rj05-f-gateway-node` fueron 6,8 s, aunque las 8 réplicas de n3
  estaban listas a 1,5 s del `docker start` (`replica.ready` en su log) y los líderes ya le
  replicaban. La misma variabilidad estaba en las tandas anteriores (0,1–7,4 s) y no afecta al
  cliente (búsquedas con cobertura completa); el dato de recuperación de RJ-06 sale de los logs
  del storage. **Causa encontrada después, en RJ-09:** gRPC solo vuelve a resolver el nombre de
  un nodo cada 30 s, así que un canal hacia un nodo que volvió con otra IP seguía probando la
  vieja; desde RJ-09 los canales la resuelven como mucho cada 1 s
  (`grpc.dns_min_time_between_resolutions_ms`, `src/dvs/native/transport.py`). Estas 12
  ejecuciones son anteriores a ese arreglo.
- La clase P se probó con dos particiones 2|3 concretas; particiones asimétricas o en varias
  piezas no se ejecutaron (el inyector las admite).
