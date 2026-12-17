-- One database per node (names match the node services), plus the portal's for later.
-- Runs only when the data volume is empty. To re-run it:
--   docker compose -f infra/docker-compose.local.yml down -v
CREATE DATABASE node1;
CREATE DATABASE node2;
CREATE DATABASE node3;
CREATE DATABASE node4;
CREATE DATABASE node5;
CREATE DATABASE portal;
    