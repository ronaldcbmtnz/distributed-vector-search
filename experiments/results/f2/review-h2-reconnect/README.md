# Revisión de la Fase 2, hallazgo H2 — un nodo reiniciado tardaba segundos en ser visto

| Campo | Contenido |
|---|---|
| Escenario | El de la revisión: `node-kill` del líder de s0 y de un seguidor de s0 con carga E1 (8 clientes del SDK), 10 s caídos y `docker start`; clúster nuevo por ejecución |
| Afirmación | Un nodo que vuelve se reincorpora solo y pronto: cada líder vuelve a hablarle en cuanto su proceso storage arranca |
| Observado antes | En la revisión, réplicas del nodo reiniciado sin estar listas 5,5 s. Reproducido aquí 2 de 3 veces (`h2-repro-*`): enlaces que tardan 4,8 y 6,2 s mientras otros, hacia el mismo nodo, tardan < 1 s |
| Evidencia | Logs del storage (`storage.started`, `raft.peer_recovered`), traza interna de gRPC (`GRPC_TRACE=subchannel,pick_first,dns_resolver,cares_resolver`), `summary.json` y el extracto [`trace-excerpt-before.txt`](trace-excerpt-before.txt) |

**Causa.** Desde RJ-09 los canales vuelven a resolver el nombre del par tras cada fallo
(`grpc.dns_min_time_between_resolutions_ms` = 1000, para seguir a un nodo que vuelve con otra IP).
El DNS de Docker no resuelve un contenedor parado ("general failure"). gRPC pasa ese error al
balanceador (`pick_first` "received update with address error"), el canal se queda sin dirección y
la resolución se reintenta con *backoff* exponencial: en el extracto, el canal del storage de n3
hacia n1 falla a +1,2, +1,5, +2,5, +4,0 s y solo resuelve 7 s después, cuando n1 llevaba 6 s
arriba. Antes de RJ-09 el canal conservaba la IP vieja y reconectaba en < 1 s, salvo si la IP
cambiaba. La seguridad no se ve afectada (checker limpio en todas).

**Arreglo.** IP fija para cada nodo en el Compose y los 5 nombres en `/etc/hosts` de todos los
contenedores (`extra_hosts`): el nombre se resuelve sin preguntar al DNS de Docker, también con el
nodo parado, y un nodo reiniciado conserva su IP (dos nodos ya no pueden intercambiarlas; `dvs-to`
sigue como segunda defensa). Test: `test_native_deploy.py::test_every_node_has_a_fixed_address_that_every_container_knows`.

| Ejecución | Enlace más lento tras arrancar el storage | Réplicas listas tras recuperar | Errores de dirección en `pick_first` | Checker |
|---|---|---|---|---|
| `h2-repro-1` (antes) | 0,23 s | 1,1 s | 47 | 0 violaciones |
| `h2-repro-2` (antes) | **6,22 s** | **7,3 s** | 35 | 0 violaciones |
| `h2-repro-3` (antes) | **4,79 s** | **5,7 s** | 45 | 0 violaciones |
| `h2-fixed-1` (después) | 0,82 s | 1,5 s | **0** | 0 violaciones |
| `h2-fixed-2` (después) | 1,01 s | 1,8 s | **0** | 0 violaciones |
| `h2-fixed-3` (después) | 0,78 s | 1,8 s | **0** | 0 violaciones |

**Incertidumbre.** Tres ejecuciones por variante. Siguen fallando las consultas IPv6 de los nombres
(no hay registros AAAA), pero la IPv4 sale de `/etc/hosts` y la resolución completa no falla. En
otra máquina, la subred `172.30.207.0/24` podría chocar con otra red de Docker: se cambia con
`DVS_NET` (ver la cabecera de `deploy/native/docker-compose.yml`).
