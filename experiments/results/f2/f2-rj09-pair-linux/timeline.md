Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.116 |
| Mueren n3, n5 (SIGKILL) | [0.0, 0.0] |
| Docker termina de desmontar los contenedores (`die`) | [0.159, 0.223] |
| Primera escritura que falla | empezó a 0.127 s: transport_error |
| Pre-voto en s3 | 1.102 |
| Elección en s3 | 1.106 |
| Líder nuevo de s3 | n4 (término 2) a 1.111 s |
| Gateways que aprenden el líder nuevo | n1 1.564 s, n2 1.371 s, n3 16.179 s, n4 1.396 s, n5 16.037 s |
| Primera escritura comprometida en s3 (`write.committed`) | n4, término 2, seq 127, a 1.409 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.067 s / 1.638 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 1.419 s, respondida a 1.429 s |
| Vuelven los contenedores (`start` de Docker) | [15.333, 15.505] |
| Proceso storage arrancado (log leído del disco) | n3: 15.965 s, 161 entradas en 6.7 ms; n5: 15.796 s, 161 entradas en 12.6 ms |
| Todas sus réplicas listas otra vez | 16.923 |

Hueco de escrituras: sonda 1.705 s (fallos {'unavailable': 16}); cliente con los 5 gateways 1.545 s.
Escrituras respondidas tras la primera muerte: 111, confirmadas 106, fallidas {'transport_error': 1, 'unavailable': 4} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 5, respondidas 5, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 5}, motivos de ausencia {}, errores {}.
