INSERT INTO account (id, created_at) VALUES (0, now());
INSERT INTO engine_partition (partition_id) VALUES (0), (1), (2), (3);
INSERT INTO instrument (symbol, partition_id) VALUES
    ('ALFA', 0), ('BETA', 0), ('GAMA', 1), ('DELT', 1), ('EPSI', 2), ('ZETA', 2), ('IOTA', 3), ('KAPA', 3);
