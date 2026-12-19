# RJ-12 — Ensayo cruzado: un tipo de fallo nuevo (`proc-pause`), predicho y medido

| Campo | Contenido |
|---|---|
| Pieza modificada | El inyector de fallos (`experiments/faults_native.py`, J-14): tipo nuevo `proc-pause:NODO/storage\|gateway`, `SIGSTOP` por pidfile y `SIGCONT` al recuperar; cuenta como un componente caído; `heal` reanuda lo que una ejecución interrumpida dejara congelado. Tests en `tests/unit/test_faults_native.py`; el harness y `rj_analysis.py` lo tratan como un fallo del storage |
| Qué tiene de distinto | Es el único fallo en el que el proceso ni muere ni responde: el núcleo mantiene abiertos sus sockets (nadie recibe un error de conexión, solo vencen los plazos), el supervisor no lo relanza y al reanudarse sigue con su estado: un **líder zombi** de un término que ya acabó |
| Predicción | [`prediction.md`](prediction.md), escrita a las 18:58 UTC, antes del primer fallo (19:02:52 UTC) |
| Ejecuciones | `experiments/runner_native.py --scenario e1`, `--fault proc-pause:leader:s0/storage --fault-after 2 --fault-duration 10`, clúster nuevo con volúmenes vacíos, configuración de RJ-04. [`f2-rj12-proc-pause`](../f2-rj12-proc-pause/): 8 clientes, como RJ-05. [`f2-rj12-proc-pause-light`](../f2-rj12-proc-pause-light/): 2 clientes, para separar el efecto del fallo de la saturación del anfitrión |
| Entorno | Windows + Docker Desktop. Windows tenía reservados los puertos 8081-8180, así que los gateways se publicaron en 18081-18085 (un `override` de Compose y las URL del inyector, sin cambios en el código). Los 5 nodos, la carga y el inyector comparten la máquina |
| Referencia del tiempo | `fault_applied` del inyector (cuando vuelve el `docker exec ... kill -STOP`). El `SIGSTOP` ocurrió entre el último log del storage congelado y ese instante: −0,30 s en la primera ejecución y −0,76 s en la segunda |

## Resultado frente a la predicción

| # | Predicción | Medido | ¿Se cumplió? |
|---|---|---|---|
| P1 | Una elección por shard que lideraba el nodo congelado, líder nuevo a 1-2 s; ninguna en los demás | 8 clientes: `n2` lideraba `s0` y `s2`; pre-votos a 0,85 s y 1,16 s, líderes nuevos (`n3`) a 1,47 s y 1,50 s. 2 clientes: `n2` lideraba `s0`; líder nuevo a 0,76 s (1,52 s después del último log de `n2`). Ninguna elección en otros shards durante la ventana | Sí |
| P2 | Las escrituras al líder congelado esperan el plazo entero y acaban en **504**, no en 503; failover ~2-2,5 s | Los gateways respondieron `deadline_exceeded` (504): 8 y 1 veces en la ventana; ningún 503. Failover de la sonda en `s0`: **2,59 s** con 2 clientes; **3,8 y 4,3 s** con 8 | Sí el mecanismo; el tiempo, solo sin saturación (abajo) |
| P3 | Los 504 se resuelven reintentando con el mismo `request_id`; 0 duplicadas | Con 2 clientes, la escritura de la sonda que llegó a `n2` justo antes de congelarse ya estaba replicada en mayoría: el reintento fue al líder nuevo, que respondió con **el mismo token** (`write.dedup_hit`, `seq 695`, `created: false`). Todas las escrituras de la ventana acabaron confirmadas (283 y 361) | Sí |
| P4 | Búsquedas sin parciales por el fallo | No evaluable aquí: el anfitrión ya estaba saturado antes del fallo (43 de 54 y 28 de 34 búsquedas parciales en la ventana previa) | — |
| P5 | Al `SIGCONT`, el zombi se baja sin elección y no perturba | Se bajó por término mayor (`stepped_down`, `higher_term`) a 0,09 s de despertar (2 clientes) y a 0,55-0,6 s (8 clientes, en los dos shards). Después lanzó pre-votos (6 y 17) mientras rehacía sus conexiones, y **ninguno prosperó**: 0 elecciones en los 30 s siguientes. No hubo nada que truncar: su última entrada (`seq 695`, término 2) ya estaba en la mayoría y en el log del líder nuevo; al despertar registró su compromiso (`write.committed` de esa misma entrada), sin conflicto | Sí, con un matiz: no había entradas sin replicar |
| P6 | 0 violaciones del checker | **0 violaciones** en las dos: 9 821 y 13 044 escrituras confirmadas, 7 008 y 6 008 lecturas `strong` finales, ninguna perdida | Sí |

## Lo que no se predijo

- **Un cliente con plazo justo confunde "gateway esperando a un zombi" con "gateway caído".** La
  sonda del harness usa 2,5 s de plazo, medio segundo más que el plazo de escritura del gateway
  (2 s). Con el anfitrión saturado, el 504 llegó después de esos 2,5 s: el SDK dio el gateway por
  caído, lo apartó (1 s de enfriamiento) y perdió otro intento en un segundo gateway que también
  esperaba al zombi. De ahí los 3,8-4,3 s con 8 clientes. El plazo por defecto del SDK (5 s) deja
  margen; la regla general es que el plazo del cliente tiene que superar el de escritura del
  gateway más su cola.
- **Elecciones durante la carga del dataset, antes del fallo**: 1 con 8 clientes; 13 con 2, en 3
  episodios (y una más con 2 clientes, 150 s después del fallo y con la carga en marcha, por
  *check quorum*). En cada ejecución, un líder depuesto truncó su cola sin confirmar (58 y 61
  entradas de un lote de la carga). En los dos clústeres los líderes se concentraron en `n1` (6 y
  7 de 8 shards, sin rebalanceo: §6 del informe); con la carga masiva ese nodo dejó de latir a
  tiempo en un anfitrión saturado. El checker no encontró nada, y no tienen que ver con el fallo;
  en Linux, con la misma configuración, RJ-04 midió 0 elecciones en 10 minutos de carga
  sostenida.

**Conclusión.** El modelo explicó el fallo nuevo: el líder congelado no puede confirmar nada sin
mayoría, los términos lo desautorizan al despertar y el pre-voto impide que perturbe. Lo único que
cambia respecto a un `kill -9` es lo que ve el cliente: plazos vencidos (504, resultado
desconocido, resuelto por la deduplicación) en lugar de errores inmediatos (503). Para medir P4 y
los tiempos sin saturación falta repetirlo en Linux.
