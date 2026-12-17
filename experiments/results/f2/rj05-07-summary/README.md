# RJ-05, RJ-06 y RJ-07 — Dos fallos, recuperación y partición (Compose con el nodo real)

Doce ejecuciones de `experiments/runner_native.py`, cada una sobre un clúster nuevo con volúmenes
vacíos, lanzadas con `experiments/rj05_07.sh` (~45 min) y resumidas con
`experiments/rj_analysis.py` (`pairs.md`/`pairs.json`, `recovery.json`, `partition.json`). Cada
ejecución tiene su carpeta en `experiments/results/f2/f2-rj0*` (`report.md`, `run.json`, historias
y logs). Configuración: imagen `Dockerfile.offline`, S = 8, RF = 5, tiempos de producción (sin
calibrar aún: RJ-04), una sola máquina de 16 núcleos para los 5 nodos y los clientes.

## RJ-05 — Un par de fallos por clase (informe §5.2)

| Campo | Contenido |
|---|---|
| Workload | E1 mixto: 8 clientes del SDK (4 buscan, 4 escriben) repartidos entre los 5 gateways con failover, 5 000 vectores, 2 000 operaciones de cada tipo; una sonda de escritura por shard cada 0,2 s |
| Afirmación | Con 2 componentes caídos cualesquiera, las búsquedas siguen con cobertura completa (REQ-7.1), las escrituras vuelven tras una ventana acotada `T_FAILOVER` ≤ 10 s (REQ-7.2) y nada confirmado se pierde (REQ-7.3) |
| Disparo | Dos fallos a la vez con el inyector de J-14 a los 2 s de carga, 10 s; luego recuperación y espera a un clúster sano |
| Evidencia | Checker de historias (G1–G7) con lectura `strong` final de cada id escrito, `durability_check`, failover por shard medido con la sonda, logs de Raft |

Resultado (`pairs.md`): **0 violaciones y 0 escrituras confirmadas perdidas en las 8**, y **todas las
búsquedas de la ventana con cobertura completa** (de 678 a 924 por ejecución, 0 parciales). Las
escrituras no confirmadas son 503 de la ventana de elección (reintentables; el checker las trata
como "pudo aplicarse") y aparecen solo cuando cae algún líder.

| Clase | Pares | Shards sin líder | Failover de esos shards | Resto de shards |
|---|---|---|---|---|
| A. 2 gateways | `proc-kill` de los gateways de n2 y n4 | 0 | — | 0,08 s |
| B. gateway + storage | storage del líder de s1 + gateway de un seguidor de s1 | 2 | 1,3 s | 0,08 s |
| C. 2 storage sin líderes | storage de n2 y n3 (no lideraban nada) | 0 | — | 0,17 s |
| D. 2 storage con líderes | storage del líder y de un seguidor de s0 | 5 | 1,3 s | 0,15 s |
| E. 2 nodos | `docker kill` de n1 y n2; del líder y de un seguidor de s0 | 6 y 7 | 3,7 s y 3,5 s | 0,3 y 0,2 s |
| F. proceso + otro nodo | gateway de n1 + nodo n3; storage del líder de s1 + nodo de un seguidor | 0 y 4 | — y 1,6 s | 0,1 s |

Por qué la clase E tarda más que la D: la elección es igual de rápida (s1, `f2-rj05-e-two-nodes`:
líder nuevo a los 0,94 s), pero los gateways lo aprenden con el sondeo de `Status` (1 s: lo ven a
los 1,85 s) y el coordinador usa además una copia del mapa de shards con caducidad de 2 s
(`timeouts_ms.map_cache_ttl`), así que envía al líder nuevo hacia los 3,7 s. En la clase D el
gateway del nodo caído sigue vivo y recibe la pista `not_leader`. Para RJ-04: bajar esa caducidad,
que en F2 solo protege una lectura en memoria del seguimiento de líderes.

## RJ-06 — Recuperación con 100 000 vectores (RNF-1)

| Campo | Contenido |
|---|---|
| Workload | E1 con 100 000 vectores cargados (unas 100 300 entradas de log por nodo), 4 clientes |
| Disparo | A los 5 s, `docker kill` del nodo que lideraba s0 durante 30 s (se pierde 30 s de escrituras); y, aparte, `kill -9` de su proceso storage (lo relanza el supervisor) |
| Afirmación | El componente vuelve solo, se pone al día y queda listo (REQ-7.4); nada confirmado se pierde |

| Ejecución | Entradas leídas del disco | Lectura del log | Réplicas listas (la más lenta) | Listo tras recuperar (runner) | Al final |
|---|---|---|---|---|---|
| `f2-rj06-node-kill` | 100 251 | 0,31 s | 8 de 8 en 2,3 s | 3,3 s (incluye `docker start`) | al día; checker 0 violaciones, 0 perdidas |
| `f2-rj06-proc-kill` | 100 336 | 0,32 s | 8 de 8 en 2,5 s | 0,2 s (el supervisor lo relanzó a los 1,1 s del `kill -9`) | al día; checker 0 violaciones, 0 perdidas |

Las búsquedas parciales de estas ejecuciones (≈ 15 %, también antes del fallo) son la saturación
conocida del índice exacto con 100 000 vectores (R-16, F16), no efecto del fallo.

## RJ-07 — Partición 2|3, heal y líder zombi

| Campo | Contenido |
|---|---|
| Disparo | `partition:n1,n2\|n3,n4,n5` (A) y `partition:n4,n5\|n1,n2,n3` (B), iptables `DROP` en los dos sentidos, 15 s |
| Sonda | Durante la partición, `experiments/partition_probe.py` lee **por un gateway de la minoría** sin failover: `get` `strong` y `eventual` de los ids de la sonda de escritura y búsquedas `eventual` |
| Afirmación | La minoría no confirma nada (REQ-7.6) y sigue sirviendo `eventual` (C4-2); el líder aislado renuncia solo (C3-2) y nunca sirve una lectura `strong` atrasada (G7); al reparar, sus entradas sin confirmar se truncan y ninguna réplica aislada provoca una elección (C3-1) |

| Comprobación | A | B |
|---|---|---|
| Líderes aislados en la minoría | 6 shards | 1 shard |
| Renuncia por `check_quorum` | los 6, a 1,4–1,6 s | a 1,4 s |
| Líder nuevo en la mayoría (término 2) | a 0,9–1,4 s | a 1,0 s |
| Confirmaciones en la minoría | 0 | 0 |
| Elecciones de la minoría (solo pre-votos) | 0 (144 pre-votos) | 0 (156 pre-votos) |
| `strong` por la minoría | 152 de 152 → 503 | 152 de 152 → 503 |
| `eventual` por la minoría | 152 de 152 respondidas | 152 de 152 respondidas |
| Búsquedas por gateways de la minoría | 425 de 425 completas | 420 de 420 completas |
| Truncados tras el heal | 8, entre 0,25 y 0,6 s | 0 (el líder aislado no llegó a añadir nada) |
| Elecciones tras el heal | 0 | 0 |
| Checker / perdidas | 0 violaciones / 0 | 0 violaciones / 0 |
| Failover visto por el cliente | 3,4 s | 2,8 s |

En B, una escritura enviada al final se confirmó a través del gateway de n5 (minoría) antes de
que el inyector registrara el heal: la confirmó el líder n1 (mayoría) cuando las reglas de n5 ya
estaban quitadas (el heal va contenedor a contenedor). Ningún nodo de la minoría confirmó nada.

## Hallazgo corregido por el camino: keepalive en los canales gRPC

La primera tanda (antes del cambio; resultados en `*-before-keepalive.json`) cumplía también todas
las garantías, pero tras el heal algunos enlaces tardaban **11 s** en volver: la conexión TCP
abierta sobrevivía a la partición con `DROP` y TCP solo retransmitía cuando vencía su temporizador
ya muy crecido. Se ve en los logs (`raft.peer_recovered` a +26,5 s con el heal a +15,4 s). Se
activó keepalive HTTP/2 en los canales (ping cada 1 s; el servidor lo admite) y se repitieron las
12 ejecuciones:

| Medida | Antes | Con keepalive |
|---|---|---|
| Último truncado tras el heal (A) | +11,1 s | +0,6 s |
| Búsquedas por la minoría con cobertura completa | 678 de 719 | 845 de 845 |
| Failover visto por el cliente en la partición | 6,9 / 7,5 s | 3,4 / 2,8 s |
| Nodo de RJ-06 listo tras recuperar | 11,9 s | 3,3 s |

## Incertidumbre restante

- Una ejecución por par (dos en E y F); los tiempos dependen de qué réplica agota antes su
  temporizador y del reparto de líderes, que Raft no equilibra.
- Los 5 nodos y los clientes comparten una máquina: en 2 de las 8 ejecuciones de RJ-05 hubo una
  elección más de las que pedían los fallos (CPU compartida, RJ-04), sin efecto en las garantías.
- La clase P se probó con dos particiones 2|3 concretas; particiones asimétricas o en varias
  piezas no se ejecutaron (el inyector las admite).
