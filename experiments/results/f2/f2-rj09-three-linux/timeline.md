Fuente de los instantes del fallo: docker kill events (SIGKILL).

| Evento | Δt desde la primera muerte (s) |
|---|---|
| Última escritura confirmada antes del fallo | -0.115 |
| Mueren n5, n4, n3 (SIGKILL) | [0.0, 0.002, 0.002] |
| Docker termina de desmontar los contenedores (`die`) | [0.154, 0.228, 0.278] |
| Primera escritura que falla | empezó a 0.127 s: transport_error |
| Pre-voto en s3 | 1.282 |
| Elección en s3 | 17.331 |
| Líder nuevo de s3 | n1 (término 2) a 17.335 s |
| Gateways que aprenden el líder nuevo | n1 17.34 s, n2 17.379 s, n3 17.648 s, n4 17.346 s, n5 17.505 s |
| Primera escritura comprometida en s3 (`write.committed`) | n1, término 2, seq 127, a 17.344 s |
| Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo | -0.076 s / 17.363 s |
| Cliente con los 5 gateways: primera escritura confirmada de nuevo | empezó a 17.102 s, respondida a 17.406 s |
| Vuelven los contenedores (`start` de Docker) | [15.399, 15.551, 15.741] |
| Proceso storage arrancado (log leído del disco) | n5: 16.285 s, 161 entradas en 6.5 ms; n4: 16.007 s, 161 entradas en 9.0 ms; n3: 15.917 s, 161 entradas en 18.0 ms |
| Todas sus réplicas listas otra vez | 17.361 |

Hueco de escrituras: sonda 17.439 s (fallos {'unavailable': 173}); cliente con los 5 gateways 17.522 s.
Escrituras respondidas tras la primera muerte: 111, confirmadas 45, fallidas {'transport_error': 3, 'unavailable': 63} (resultado desconocido: 0).
Búsquedas mientras las escrituras fallaban (último token confirmado): 66, respondidas 66, parciales 0, cobertura mínima 1.0, shard s3 {'ok': 66}, motivos de ausencia {}, errores {}.
