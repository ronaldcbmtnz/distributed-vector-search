# RJ-01 — `kill -9` de un proceso storage en plena carga de escrituras

| Campo | Contenido |
|---|---|
| Escenario | F1/F2 de la metodología (crash de un proceso y reinicio) con el nodo real en el Compose `dvs-f2` |
| Workload | 4 clientes del SDK con failover entre los 5 gateways, 60 s sin pausa; cada cliente sobrescribe 100 ids propios y borra a veces (5 %); al final, lectura `strong` de cada id tocado (`experiments/sdk_writers.py`) |
| Afirmación | Ninguna escritura confirmada se pierde (REQ-7.3, G1) y el proceso vuelve solo, recupera su log del disco y se pone al día (REQ-7.4, D10) |
| Predicción | 0 violaciones del checker; escrituras de los shards que lideraba la víctima con 503 durante ~1–2 s (elección); el storage relanzado por el supervisor en < 5 s con `recovered_entries > 0` |
| Configuración | Imagen `Dockerfile.offline`, `config.native.yaml` (S = 8, RF = 5, tiempos de producción), volúmenes nuevos, commit `50a640b+dirty` |
| Disparo | A los 15 s, `kill -9` por pidfile del storage del nodo que más shards lideraba: **n1** (4 de 8) |
| Evidencia | `faults.jsonl`, `status_before.json`, `status_after.json`, `result.json`, `checker.json`, historias (`client/histories.tar.gz`) y logs JSON (`logs.tar.gz`) |

## Resultado

- **Checker: 0 violaciones** sobre 34131 escrituras confirmadas, 25
  de resultado desconocido y 400 lecturas finales `strong` (una por id).
- Las 25 escrituras no confirmadas son `503 unavailable` tras agotar los 3 reintentos
  del SDK: son la ventana de elección de C1. El checker las trata como "pudo aplicarse".
- El supervisor relanzó el storage de n1 (pid 23 → 307, `incarnation` nueva). Leyó
  **9118 entradas** del disco en 36.6 ms y sus 8 réplicas quedaron listas
  **1.57 s** después del `kill -9` (sondeo cada 0,25 s). Tras la carga, en los 8
  shards su `applied_seq` alcanza el `commit_seq` del líder.
- Los 4 shards que lideraba eligieron líder nuevo en el término 2. Ninguno de los demás cambió de
  líder.

| Shard | Líder antes | Líder después | Mayor hueco entre escrituras confirmadas |
|---|---|---|---|
| s0 | n2 | n2 | 0.69 s |
| s1 | n1 | n3 | 1.64 s |
| s2 | n1 | n3 | 1.39 s |
| s3 | n2 | n2 | 0.71 s |
| s4 | n1 | n2 | 1.30 s |
| s5 | n3 | n3 | 0.45 s |
| s6 | n1 | n5 | 1.39 s |
| s7 | n4 | n4 | 0.55 s |

El hueco de los shards de n1 (1.3–1.6 s) es el `T_FAILOVER` observado por el cliente: detección
(temporizador de elección de 1–2 s) + pre-voto + voto + no-op, más la latencia del `docker
compose exec` que mata el proceso. Los demás shards ven huecos más cortos (0.45–0.71 s) **sin**
cambio de líder: cada cliente del SDK escribe en serie, así que mientras reintenta en un shard sin
líder no escribe en los demás (bloqueo en el cliente, no en el servidor).

## Conclusión

RJ-01 cumplida: la persistencia real (`FileLogStore` con `fsync`) dentro del Raft del nodo no
pierde nada confirmado ante un `kill -9`, y el proceso vuelve solo y se pone al día. El
`T_FAILOVER` medido en Docker (1,3–1,6 s) coincide con el de los procesos locales de R-15
(1,1–1,5 s) y queda muy por debajo del techo declarado (10 s).

## Incertidumbre restante

- Una ejecución. Los tiempos dependen de qué réplica agota antes su temporizador.
- El fallo es de un solo proceso. Los pares de fallos son RJ-05; la revisión del PR #19 ya
  probó `kill -9` de un storage + `docker kill` de otro nodo (0 violaciones).
- El instante exacto del `kill` está entre las marcas `sent` y `done` de `faults.jsonl`.

Reproducir: `sg docker -c experiments/rj01_kill9.sh` (unos 2,5 min).
