# Campaña de fallos y carga

> ⬜ **Esqueleto con la lista de escenarios prevista.** Los escenarios se derivan del diseño y de
> las garantías declaradas, no al revés.

## Workloads reutilizables

La última columna son los `args` de una entrada del catálogo
([`interfaces_internas.md` §16](../interfaces_internas.md)).

| ID | Workload | Descripción | Cómo se pide |
|---|---|---|---|
| W1 | Sanity secuencial | upsert → get → search → delete → search | Tests de contrato (`tests/contract/`) |
| W2 | Concurrentes independientes | N clientes, ids disjuntos, 80 % búsquedas / 20 % escrituras | `{scenario: mix, write-percent: 20}` |
| W3 | Hot key / hot shard | Las escrituras, concentradas en 16 ids de un mismo shard. Una búsqueda siempre toca todos los shards; las lecturas por id de ese shard son las de E3 | `{scenario: mix, write-percent: 50, hot-shard: 0}` y `{scenario: e3, hot-shard: 0}` |
| W4 | Read-heavy / write-heavy | 95/5 y 30/70 | `{scenario: mix, write-percent: 5}` y `{…, write-percent: 70}` |
| W5 | Fan-out | Búsquedas con k alto y filtros poco selectivos (todas las consultas tocan todos los shards) | `{scenario: e2, k: 100, filter-percent: 90}` |
| W6 | Carga masiva | Lote de 100 000 vectores (mide el throughput de escritura) | `{scenario: load, vectors: 100000, clients: 1}` |

F11 y P5 tienen una carga propia, sin búsquedas: escribir un id y leerlo `D` ms después en cada nivel de
consistencia, con `{scenario: read-back, read-after: "0,50,150", clients: 6}`.

## Campaña mínima común (metodología)

| # | Requisito de la metodología | Escenario(s) | Afirmación bajo prueba | Estado |
|---|---|---|---|---|
| 1 | Comportamiento normal | **F0** baseline con W2/W4 | Latencias y throughput de referencia; recall = 1 | ⬜ |
| 2 | Crash de un nodo de servicio | **F1** (follower), **F15** (líder de shards) | Búsquedas con cobertura completa; escrituras tras la elección | ⬜ |
| 3 | Crash/restart y recuperación | **F2** | La réplica vuelve, se pone al día y queda "lista"; se mide el tiempo | ⬜ |
| 4 | Degradación por retraso o pérdida | **F3** (netem delay), **F4** (loss) | El hedge contiene el p99; detector sin elecciones espurias excesivas | ⬜ |
| 5 | Partición y heal/reconciliación | **F5** (partición 2\|3), **F7** (heal) | La minoría no confirma; tras el heal se truncan las entradas no confirmadas | ⬜ |
| 6 | Duplicado / respuesta perdida | **F8**, **F9** | Mismo `request_id` → mismo resultado, sin duplicados ni pisadas | ⬜ |
| 7 | Workload concurrente | W2 + W3 + checker | Ninguna mezcla vector/metadatos; prefijos consistentes | ⬜ |
| 8 | Sobrecarga sostenida | **F16**, **F17** | Rechazo `overloaded` rápido; sin colapso ni amplificación | ⬜ |

## Otros escenarios del vocabulario del curso

| ID | Aplica | Escenario / justificación |
|---|---|---|
| F6 | Sí | Partición en la que ningún lado es especial. Con 5 nodos no hay dos mitades iguales: el equivalente es `n1,n2\|n3\|n4,n5`, donde nadie tiene mayoría (F6b); `n1\|n2\|n3,n4,n5` es el caso intermedio (F6a) |
| F10 | Sí | Descubrimiento obsoleto: gateway con caché de líder vieja → `not_leader` + pista |
| F11 | Sí | Lectura de réplica atrasada: `eventual` frente a `read_your_writes` frente a `strong` |
| F12 | Sí | Escrituras concurrentes conflictivas sobre el mismo id: el orden del líder decide. E3 no las producía antes de la Fase 3 (abajo) |
| F13/F14 | **No** | No hay 2PC: ninguna operación toca más de un shard (D01) |
| F18 | **No** (salvo extensión) | Membresía estática; no hay churn por diseño (D11) |
| F19 | **No** | No hay escrituras desconectadas: la minoría no escribe (no hay CRDT) |
| F20 | Sí | Operación no autorizada: API key inválida o colección sin permiso |
| F21 | Sí | Replay de una mutación autenticada → dedup |

### F12 — qué probaba E3 y qué no

En las fases 1 y 2, E3 recorría sus 16 ids por turnos. Con 4 escritores, a cada id le tocaba siempre el
mismo, así que dos escrituras del mismo id nunca coincidían: en `f1-e3` y en `f2-e3` hay 2000
escrituras cada una y **0 conflictos**. Lo que sí prueban, y es lo que dice el informe entregado, es que
una lectura durante una escritura no mezcla vector y metadatos (G3).

Desde la Fase 3 cada operación sortea su id con una semilla fija, y varios escritores coinciden en el
mismo. `run.json` cuenta los conflictos (`write_conflicts`): escrituras confirmadas que empezaron con otra
confirmada del mismo id todavía en vuelo. Una ejecución de F12 con 0 no vale como evidencia.

## Campaña específica del proyecto (P19)

| ID | Escenario | Afirmación bajo prueba |
|---|---|---|
| P1 | **Dos fallos simultáneos**, por clases de pares (2 nodos; líder + follower del mismo shard; gateway + nodo; 2 gateways) | Funcionalidad completa tras `T_FAILOVER`; ninguna escritura confirmada perdida |
| P2 | **Shard no disponible** (> 2 fallos o plazo corto) y política de parciales | Respuesta dentro del plazo, marcada; `allow_partial=false` → 503 |
| P3 | **recall@k frente a cobertura** en modo degradado | recall ≈ fracción del top-k verdadero alojada en shards presentes (métrica diferenciadora) |
| P4 | **Líder zombi:** el líder viejo aislado reaparece | Sus escrituras no se confirman; se truncan al reconectarse |
| P5 | **Upsert seguido de búsqueda inmediata** sin token / con token / `strong` | La ventana de lectura obsoleta existe con `eventual` y desaparece con RYW o `strong` |
| P6 | **`kill -9` durante una carga masiva** | Qué estado queda, quién lo recupera, nada confirmado se pierde |
| P7 | **Reinicio de una réplica en mitad de una votación** | No vota dos veces en el mismo término (votos persistidos) |
| P8 | **Detector bajo retraso** | Latencia de detección y número de falsas sospechas o elecciones espurias |
| P9 | **Reinicio simultáneo** de los 5 nodos, y de 2, bajo búsquedas | Una réplica que vuelve no sirve hasta ponerse al día: si falta algo, la respuesta lo dice (G8) |

### P7 — por qué se cubre con tests y no con un experimento

**Qué hay que probar.** Una réplica que vota, muere y vuelve no puede votar a otro candidato en el
mismo término: dos votos permitirían dos líderes en un término (*Election Safety*).

**Por qué no en el Compose.** La ventana peligrosa va de decidir el voto a que llegue al otro nodo, y
dura lo que un `fsync`. Un `kill -9` lanzado desde fuera no acierta en ella de forma repetible, y
una ejecución limpia no distinguiría «lo hace bien» de «no cayó en la ventana». Un test determinista
coloca el corte justo ahí.

| Qué se comprueba | Test |
|---|---|
| El voto se persiste en el mismo paso que la respuesta, y antes de enviarla | `test_election.py::test_vote_is_persisted_in_the_same_ready_as_the_reply`; `test_replica_writes.py::test_vote_reply_is_sent_only_after_the_vote_is_persisted` |
| Tras reiniciar, no vota a otro en el mismo término | `test_election.py::test_no_second_vote_in_the_same_term_after_a_restart` |
| Si el disco falla al guardar el voto, no contesta y se detiene | `test_replica_writes.py::test_storage_error_halts_the_replica_without_answering` |
| Un corte entre las dos escrituras de un mismo paso deja un disco que arranca | `test_replica_writes.py::test_a_crash_between_the_writes_of_one_ready_leaves_a_store_that_restarts` |
| El fichero del voto nunca queda a medias (temporal, `fsync`, `rename`) | `test_file_store.py::test_a_hard_state_never_renamed_is_ignored` |
| Caídas y reinicios al azar en mitad de elecciones | `test_fuzz.py`, 500 semillas (`make test-raft-long`) |
| El comprobador vería el fallo si existiera | `test_mutations.py`, mutación `double_vote` → `Election Safety` |

**Incertidumbre.** El reinicio del fuzz ocurre entre pasos del núcleo, no a mitad de una escritura; ese
hueco lo cubren los tests de la réplica y del disco, con un caso cada uno.

## Plantilla de registro experimental (por experimento)

```
### <ID> — <título>
- Escenario:
- Workload:
- Afirmación bajo prueba:
- Predicción:
- Configuración: (nodos, S, RF, plazos, nº de vectores, d, semilla, commit)
- Trigger del fallo: (tipo, objetivo, inicio, fin)
- Evidencia recogida: (rutas a logs/CSV/historias)
- Resultado observado:
- Conclusión:
- Incertidumbre restante:
```

## Números a reportar siempre

- QPS.
- Nº de vectores y dimensión, S y RF.
- p50/p95/p99 global y por shard.
- Fracción de parciales y recall@k.
- Retraso de replicación.
- Tiempo de failover.
- Tiempo de recuperación.
