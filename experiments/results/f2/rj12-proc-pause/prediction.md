# RJ-12 — Ensayo: fallo nuevo `proc-pause` (predicción escrita antes de medir)

**Pieza modificada:** el inyector de fallos (`experiments/faults_native.py`), que gana el tipo
`proc-pause:NODO/storage|gateway`: `SIGSTOP` al proceso por su pidfile y `SIGCONT` al recuperar.
A diferencia de `proc-kill`, el proceso no muere: el núcleo mantiene abiertos sus sockets, el
supervisor no lo relanza y, al reanudarse, sigue con el estado que tenía.

**Ejecución prevista:** `experiments/runner_native.py --scenario e1 --queries 2000 --clients 8`
(4 clientes buscan con `eventual` y 4 escriben, SDK sobre los 5 gateways, 5 000 vectores),
`--fault proc-pause:leader:s0/storage --fault-after 2 --fault-duration 10`, sobre un clúster
nuevo con volúmenes vacíos y la configuración de RJ-04. Comparación: la clase D de RJ-05 (`kill -9`
del storage del líder de `s0` y de un seguidor; failover de 1,5 s).

| # | Predicción | Por qué |
|---|---|---|
| P1 | En cada shard que lideraba el nodo congelado, un pre-voto y **una** elección, con líder nuevo a ~1,2-1,3 s (rango 1-2 s) del `SIGSTOP`; **ninguna** elección en los demás shards | Los 4 seguidores dejan de recibir latidos; el primero en agotar su plazo aleatorio en [1, 2) s lanza el pre-voto: el mínimo de 4 uniformes vale de media 1 + 1/5 = 1,2 s |
| P2 | Las escrituras de esos shards **no** fallan rápido con 503 como con `kill -9`: las que llegan al líder congelado esperan el plazo de escritura entero (2 s) y terminan en **504** (resultado desconocido). Failover medido por la sonda: **~2-2,5 s** (frente a 1,5 s de la clase D) | La conexión sigue abierta y nadie contesta: solo el plazo termina la llamada. El gateway deja de mandarle escrituras cuando el sondeo (≤ 0,5 s tras la elección) le trae al líder nuevo, pero la que ya estaba en vuelo espera hasta los 2 s |
| P3 | Más escrituras de resultado desconocido en la ventana que en la clase D, y el checker las acepta: 0 duplicadas | El SDK reintenta un 504 con el mismo `request_id` (D07) |
| P4 | Búsquedas con cobertura completa (0 parciales por el fallo): la réplica congelada se esquiva con el *hedge* a los 120 ms; la cola de latencia sube ~120 ms en las búsquedas que la tocan | 4 de 5 réplicas de cada shard siguen vivas y `eventual` sirve desde cualquiera (D09) |
| P5 | Al `SIGCONT` (12 s): el líder viejo se despierta creyéndose líder de un término acabado, envía `AppendEntries` con su término, recibe uno mayor y **se baja sin elección**; si había aceptado entradas sin replicar, se truncan (`raft.truncated`). 0 elecciones tras reanudarse; réplicas listas en < 1 s | Los términos lo desautorizan (D05); el pre-voto impide que perturbe. Ningún cliente recibió 200 por esas entradas |
| P6 | Seguridad: checker con **0 violaciones**, 0 escrituras confirmadas perdidas, ninguna lectura `strong` atrasada | Un líder zombi no puede confirmar nada sin mayoría ni servir `strong` sin ReadIndex con mayoría (D08) |
