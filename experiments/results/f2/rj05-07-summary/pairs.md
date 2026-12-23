| Clase | Ejecución | Fallos | Shards sin líder | Failover (s): sin líder / resto | Búsquedas en la ventana: completas / parciales (cobertura mín.) | Escrituras en la ventana: confirmadas / no | Checker | Perdidas | Listo tras recuperar (s) |
|---|---|---|---|---|---|---|---|---|---|
| A | `f2-rj05-a-two-gateways` | proc-kill:n2/gateway, proc-kill:n4/gateway | 0 | None / 0.158 | 871 / 0 (1.0) | 1975 / 0 | 0 violaciones | 0 | None |
| B | `f2-rj05-b-gateway-storage` | proc-kill:n4/storage, proc-kill:n1/gateway | 2 | 1.1 / 0.141 | 845 / 0 (1.0) | 2009 / 20 | 0 violaciones | 0 | 0.151 |
| C | `f2-rj05-c-two-follower-storages` | proc-kill:n3/storage, proc-kill:n5/storage | 0 | None / 0.139 | 936 / 0 (1.0) | 1725 / 0 | 0 violaciones | 0 | 0.126 |
| D | `f2-rj05-d-leader-follower-storages` | proc-kill:n1/storage, proc-kill:n2/storage | 4 | 1.388 / 0.232 | 917 / 0 (1.0) | 1589 / 28 | 0 violaciones | 0 | 0.114 |
| E | `f2-rj05-e-leader-follower-nodes` | node-kill:n3, node-kill:n1 | 5 | 1.372 / 0.275 | 826 / 0 (1.0) | 1052 / 35 | 0 violaciones | 0 | 2.063 |
| E | `f2-rj05-e-two-nodes` | node-kill:n1, node-kill:n2 | 5 | 2.709 / 0.33 | 634 / 0 (1.0) | 1028 / 42 | 0 violaciones | 0 | 2.014 |
| F | `f2-rj05-f-gateway-node` | proc-kill:n1/gateway, node-kill:n3 | 2 | 1.698 / 0.24 | 792 / 0 (1.0) | 1473 / 25 | 0 violaciones | 0 | 1.832 |
| F | `f2-rj05-f-storage-node` | proc-kill:n1/storage, node-kill:n2 | 3 | 1.454 / 0.231 | 765 / 0 (1.0) | 1354 / 26 | 0 violaciones | 0 | 0.236 |
