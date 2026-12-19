# Preparación de la defensa individual

> ⬜ **Guía de estudio.** **Cada integrante** debe poder operar el sistema y razonar sobre él
> solo. Pasar las pruebas públicas no sustituye esta competencia.

## Lo que la defensa puede pedir (metodología) y dónde prepararlo

| Puede pedir | Cómo prepararlo | Material |
|---|---|---|
| Predecir un fallo nuevo antes de inyectarlo | Practicar con escenarios no ensayados: escribir la predicción y luego ejecutar | campaña F3 |
| Localizar dónde se implementa una garantía | Mapa garantía → archivo:línea | `02_analisis_garantias.md` |
| Identificar un invariante | Lista de invariantes y su test | ídem |
| Interpretar una traza o historia | Leer logs JSON reales ordenados por term/index/query_id | informe §4.3 |
| Explicar por qué una operación es o no idempotente | upsert sin `request_id` (contraejemplo v1/v2), insert/update condicionales | intro D07 |
| Formular consistencia mediante historias observables | Historias permitidas y prohibidas por nivel | `02_analisis_garantias.md` |
| Identificar un punto único de fallo | Recorrer componentes y configuración | informe §5 |
| Justificar timeout / lease | Valores elegidos, medidos frente a p95/p99 y riesgo de elecciones espurias | intro D09, D11 |
| Modificar una parte pequeña | Ensayo: cambiar k máximo, añadir un operador de filtro, cambiar el plazo por defecto… | código |
| Comparar una arquitectura alternativa | A frente a B frente a C de D05; leaderless; gossip | intro D05 |
| Explicar una sugerencia de IA aceptada o rechazada | Lista de casos concretos (abajo) | este archivo |

## Sugerencias de IA aceptadas / rechazadas (registro)

| Fecha | Sugerencia | ¿Aceptada? | Por qué / cómo se verificó |
|---|---|---|---|
| 2026-11-23 | Usar RF = 5 en lugar del RF = 3 de la guía de diseño para cumplir la tolerancia a 2 fallos | ✅ | Argumento de quórum 2f + 1; se verificará en la campaña P1 |
| 2026-11-23 | Raft por shard en vez de plano de control + primario-backup (guía) | ✅ | Un solo protocolo; mismo coste por escritura (1 RTT a la mayoría); se verificará con tests de invariantes |
| 2026-12-12 | Núcleo de Raft puro (sin red, disco ni reloj) con contrato `Ready`/`advance` | ✅ | Permite probar sin sleeps: red simulada con semilla, checker de invariantes en cada tick, fuzz con 500 semillas y 3 mutaciones que el checker detecta |
| 2026-12-12 | Pre-voto y *check quorum* (C3-1, C3-2) | ✅ | Tests guionizados y escenarios; con procesos reales, partición 2\|3 con renuncia del líder aislado y 0 elecciones al reparar (R-15) |
| 2026-12-12 | Respuestas de consenso síncronas emparejadas con su petición por una FIFO por (par, tipo), en vez de cambiar A3 | ✅ | Test de propiedad: el núcleo responde exactamente una vez y en orden a cada petición de un par |
| 2026-12-15 | En la revisión de J-05: persistir el término y el voto **antes** que las entradas | ✅ | Reproducido: con el orden anterior, un crash entre las dos escrituras dejaba un log que no arrancaba; test que falla con el orden viejo |
| 2026-12-15 | Reparar un log corrupto borrando el directorio de la réplica (texto propuesto en J-05) | ❌ | Rechazada: con el núcleo real, una réplica vacía vota y permite elegir a un líder sin una escritura confirmada. La réplica queda caída y se declara |
| 2026-12-15 | Un test de contrato leía en `eventual` tras un `DELETE` y exigía 404 | ✅ (corregido el test) | El contrato no lo garantiza (G5); falló solo contra réplicas reales. El test lee ahora con el token (RYW) |
| 2026-12-15 | Descartar las lecturas cuyo solicitante ya se fue | ✅ | La primera medida de R-16 dio 95 elecciones por minuto y una recuperación de más de 300 s; perfil con `py-spy`. Tras el cambio: 0 elecciones y recuperación en 2,5 s; test que falla sin él |
| 2026-12-15 | Vectorizar el cálculo de distancias para liberar el GIL | ❌ | No es bit a bit idéntico en todos los casos (n = 1) y no era más rápido: medido y descartado |
| 2026-12-15 | Atribuir la saturación de búsquedas a la amplificación por *hedge* | ❌ | Hipótesis refutada midiendo sin hedge: mismo rendimiento |
| 2026-12-15 | Un candado por nodo para calcular una búsqueda a la vez | ❌ | Medido: mismo rendimiento con la mitad de CPU; no compensa la complejidad. El límite es el cálculo en serie por el GIL |
| 2026-12-15 | Expresar el objetivo de latencia de búsqueda en búsquedas/s y recalibrarlo en RJ-04 | ✅ | Los "16 clientes" eran un objetivo inicial propio; la capacidad medida es ~30–35 búsquedas/s con 100 000 vectores |
| 2026-12-16 | Registrar cada lectura en la réplica (`read.served`, con el `query_id`) a nivel DEBUG, activable con `DVS_LOG_LEVEL` | ✅ | El `query_id` no llegaba a los logs del storage (REQ-10.1). A nivel INFO serían ~240 líneas/s con la carga de R-16; tests de que cada estado de lectura emite el evento y de que en INFO no sale. La traza de §4 muestra la decisión `stale` de una réplica real |
| 2026-12-16 | Hacer RJ-01 en el Compose en vez de con procesos locales | ✅ | El `kill -9` local ya lo cubría R-15; en Docker se prueban también el supervisor y el volumen. 0 violaciones del checker con 34 131 escrituras |
| 2026-12-17 | Ante una réplica atascada tras `docker kill` de dos nodos, comprobar el destino de cada RPC interna (cabecera `dvs-to`) | ✅ | Hipótesis comprobada antes de aceptarla: copiando los discos con los nodos caídos, n2 nunca tuvo la entrada que el líder le atribuía y n1 sí; las IP de los dos contenedores se habían intercambiado. Con el arreglo, 6 de 6 ejecuciones sin atascos (antes 4 de 8) y tests que fallan sin él |
| 2026-12-17 | Tras el heal, algunos enlaces tardaban 11 s: activar keepalive HTTP/2 en los canales gRPC | ✅ | Diagnosticado con los logs (`raft.peer_recovered` 11 s después del heal solo en los enlaces que habían dado `DEADLINE_EXCEEDED`); con el cambio, truncados en < 1 s y failover de la partición de 7 s a 3 s, con las 12 ejecuciones repetidas; test que falla si el servidor no admite los pings |
| 2026-12-17 | Una escritura confirmada por un gateway de la minoría antes del heal: ¿la minoría confirmó? | ❌ | La confirmó el líder de la mayoría cuando las reglas de ese gateway ya estaban quitadas (el heal va contenedor a contenedor); ningún nodo de la minoría registró `write.committed`. La métrica excluye ahora el segundo del heal |
| 2026-12-17 | Que la réplica confirmaba entradas antes de persistirlas, o que la carga del log las perdía | ❌ | Descartadas leyendo el driver (`persistir → responder`) y `FileLogStore`, y con la copia del disco: no había cola rota ni escritura a medias |
| 2026-12-17 | RJ-04: atribuir los 3,5 s de failover de la clase E a la caché del mapa del coordinador y ponerla a 0 solo en F2 (con el sondeo a 500 ms) | ✅ | Desglosado antes con la sonda y los logs: líder nuevo a +0,97 s, gateways al tanto a +1,87 s, primera escritura a +3,77 s; test con el clúster falso que falla con la caché de 2 s; CPU del sondeo medida (250 ms costaba +2,9 puntos, se eligió 500) |
| 2026-12-17 | RJ-04: "el *hedge* amplifica la sobrecarga y hunde el caudal de 34 a 27,5/s" | ❌ (exagerada) | Lo medido es que casi cada llamada lanza su *hedge* (7,2 por búsqueda, acotado a uno por shard). La caída de respuestas/s es la aritmética de clientes en bucle cerrado esperando el plazo, y R-16 ya midió la misma capacidad sin *hedge*. Se declara solo lo medido; su efecto en el trabajo útil queda para la Fase 3 |
| 2026-12-17 | RJ-04: pasar a S = 4 porque dio más búsquedas/s con 2 clientes | ❌ | Con 4 clientes S = 8 da más; la diferencia cambia de lado y es del orden del ruido de una ejecución. S = 16 sí es peor en todo |
| 2026-12-17 | Miles de `raft.append_rejected` en un clúster sano: ¿vuelve el cruce de nodos de las IP? | ❌ | Todos en la carga por lotes de 100 000 vectores (ninguno en 10 min de escrituras sostenidas), ya en la evidencia de RJ-06; los rechazos son de lotes enviados de forma optimista que llegan después del siguiente. Sin efecto en las garantías; mejora de flujo para la Fase 3 |
| 2026-12-16 | Un test del SDK (J-12) fallaba a ratos: ¿fallo del failover? | ❌ (era el test) | Reproducido en el árbol limpio (2 de 3). El test confundía "registrada después de la caída" con "iniciada después"; corregido con el `t_inv_mono` de la historia, 6 de 6 en verde |

## Ensayos

| Fecha | Integrante | Escenario sorpresa | Predicción | Resultado | Notas |
|---|---|---|---|---|---|
| 2026-12-18 | Josué (pieza de Ronald: el núcleo Raft) | Duplicar el plazo de elección de `[1000, 2000)` a `[2000, 4000)` ms (`raft.election_timeout_ms`) y repetir el par representativo de §5.3 (cae el nodo con el líder de `s3` y otro nodo) | Tras la muerte del líder, el primero de los 3 seguidores vivos en agotar su plazo lanza el pre-voto: el mínimo de 3 uniformes en [a, b) vale de media a + (b − a)/4, así que 1,25 s → **2,5 s** (rango ~[1,9; 4] s, por la fase del último latido). Líder nuevo y hueco de escrituras ~1,25 s más tarde que en la línea base: hueco de ~3,0 s (línea base 1,79 s). Seguridad igual: 0 violaciones | Pre-voto a **1,99 s**, líder nuevo a 2,13 s, hueco de escrituras de la sonda **2,46 s**, 0 violaciones del checker (595 lecturas finales). Línea base: 1,24 s / 1,31 s / 1,79 s | Dirección y magnitud como se predijo; el valor cae cerca del borde inferior del rango: es una sola muestra de un mínimo aleatorio (para la media harían falta repeticiones). Evidencia: `experiments/results/f2/f2-rj12-election-2-4s/` (con la configuración usada); la configuración se restauró |
| 2026-12-18 | Conjunto (pieza de Josué: el inyector de fallos); Ronald lo revisa y lo explica en la defensa | Tipo de fallo nuevo `proc-pause` (`SIGSTOP`/`SIGCONT` por pidfile: un proceso congelado, ni muerto ni respondiendo) sobre el storage del líder de `s0`, 10 s, con la carga E1 de RJ-05 | Una elección por shard que lideraba, líder nuevo a 1-2 s; las escrituras al líder congelado no fallan rápido (503) sino que agotan el plazo de 2 s (**504**, resultado desconocido) y el failover sube a ~2-2,5 s (clase D: 1,5 s); el reintento con el mismo `request_id` no duplica; al `SIGCONT`, el líder zombi se baja por término mayor sin elección; 0 violaciones | Como se predijo en el mecanismo: elecciones solo en sus shards (líder a 0,76-1,50 s), 504 `deadline_exceeded` y ningún 503, reintento con el **mismo token** por deduplicación (`seq 695`), zombi bajado a 0,09-0,6 s de despertar, 0 elecciones después, 0 violaciones (9 821 y 13 044 escrituras). Failover **2,59 s** con 2 clientes; 3,8-4,3 s con 8 | No previsto: con el anfitrión saturado, el 504 llegó después del plazo de 2,5 s de la sonda, que dio por caído un gateway vivo y perdió otro intento (el plazo del cliente tiene que superar el de escritura más la cola). Búsquedas no evaluables (parciales ya antes del fallo en Docker Desktop) y elecciones durante la carga por concentración de líderes en `n1`: falta repetirlo en Linux. Evidencia: `experiments/results/f2/rj12-proc-pause/` |
