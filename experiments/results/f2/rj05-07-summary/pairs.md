| Clase | Ejecución | Fallos | Shards sin líder | Failover (s): sin líder / resto | Búsquedas en la ventana: completas / parciales (cobertura mín.) | Escrituras en la ventana: confirmadas / no | Checker | Perdidas | Listo tras recuperar (s) |
|---|---|---|---|---|---|---|---|---|---|
| A | `f2-rj05-a-two-gateways` | proc-kill:n2/gateway, proc-kill:n4/gateway | 0 | None / 0.084 | 836 / 0 (1.0) | 1931 / 0 | 0 violaciones | 0 | None |
| B | `f2-rj05-b-gateway-storage` | proc-kill:n1/storage, proc-kill:n2/gateway | 3 | 1.098 / 0.09 | 853 / 0 (1.0) | 1796 / 20 | 0 violaciones | 0 | 0.127 |
| C | `f2-rj05-c-two-follower-storages` | proc-kill:n2/storage, proc-kill:n3/storage | 0 | None / 0.109 | 862 / 0 (1.0) | 1647 / 0 | 0 violaciones | 0 | 0.127 |
| D | `f2-rj05-d-leader-follower-storages` | proc-kill:n1/storage, proc-kill:n2/storage | 4 | 1.478 / 0.234 | 896 / 0 (1.0) | 1612 / 30 | 0 violaciones | 0 | 0.171 |
| E | `f2-rj05-e-leader-follower-nodes` | node-kill:n1, node-kill:n2 | 4 | 1.598 / 0.244 | 599 / 0 (1.0) | 868 / 31 | 0 violaciones | 0 | 1.565 |
| E | `f2-rj05-e-two-nodes` | node-kill:n1, node-kill:n2 | 4 | 1.868 / 0.085 | 596 / 0 (1.0) | 894 / 38 | 0 violaciones | 0 | 1.961 |
| F | `f2-rj05-f-gateway-node` | proc-kill:n1/gateway, node-kill:n3 | 0 | None / 0.121 | 784 / 0 (1.0) | 1606 / 0 | 0 violaciones | 0 | 6.78 |
| F | `f2-rj05-f-storage-node` | proc-kill:n1/storage, node-kill:n2 | 4 | 1.41 / 0.293 | 798 / 0 (1.0) | 1307 / 19 | 0 violaciones | 0 | 0.234 |
