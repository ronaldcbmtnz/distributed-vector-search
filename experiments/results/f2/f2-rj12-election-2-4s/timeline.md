Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.004 |
| Mueren n3, n5 (SIGKILL) | [0.0, 0.032] |
| Docker termina de desmontar los contenedores (`die`) | [0.777, 1.02] |
| Primera escritura que falla | empezó a 0.215 s: transport_error |
| Pre-voto en s3 | 1.991 |
| Elección en s3 | 2.109 |
| Líder nuevo de s3 | n2 (término 2) a 2.13 s |
| Gateways que aprenden el líder nuevo | n1 2.208 s, n2 2.575 s, n3 20.36 s, n4 2.621 s, n5 19.539 s |
| Primera escritura comprometida en s3 (`write.committed`) | n2, término 2, seq 145, a 2.289 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.08 s / 2.382 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 3.501 s, respondida a 3.55 s |
| Vuelven los contenedores (`start` de Docker) | [16.734, 17.616] |
| Proceso storage arrancado (log leído del disco) | n3: 19.508 s, 179 entradas en 62.1 ms; n5: 18.681 s, 178 entradas en 71.1 ms |
| Todas sus réplicas listas otra vez | 20.256 |

Hueco de escrituras: sonda 2.463 s (fallos {'unavailable': 22}); cliente con los 5 gateways 3.553 s.
Escrituras respondidas tras la primera muerte: 99, confirmadas 96, fallidas {'transport_error': 1, 'unavailable': 2} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 3, respondidas 3, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 3}, motivos de ausencia {}, errores {}.
