-- labmanager initial schema (Ralph Loop Spec §3.1).
-- labs: declarative node groups.
CREATE TABLE IF NOT EXISTS labs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- nodes: registered physical hosts, keyed 1:1 by MAC (invariant: no golden image).
CREATE TABLE IF NOT EXISTS nodes (
    mac TEXT PRIMARY KEY CHECK (mac GLOB '[0-9a-f][0-9a-f]:[0-9a-f][0-9a-f]:[0-9a-f][0-9a-f]:[0-9a-f][0-9a-f]:[0-9a-f][0-9a-f]:[0-9a-f][0-9a-f]'),
    lab_id TEXT NOT NULL REFERENCES labs(id) ON DELETE RESTRICT,
    hostname TEXT NOT NULL,
    target_dev_id TEXT NOT NULL, -- serial or WWN matching /dev/disk/by-id/
    wol_mac TEXT,                -- secondary NIC MAC dedicated to Wake-on-LAN
    state TEXT NOT NULL DEFAULT 'IDLE' CHECK (state IN ('IDLE', 'ARMED_CAPTURE', 'ARMED_DEPLOY', 'STREAMING', 'ERROR_HALT')),
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- revisions: immutable per-node disk image snapshots.
CREATE TABLE IF NOT EXISTS revisions (
    id TEXT PRIMARY KEY, -- UUID
    lab_id TEXT NOT NULL REFERENCES labs(id) ON DELETE RESTRICT,
    node_mac TEXT NOT NULL REFERENCES nodes(mac) ON DELETE CASCADE,
    seq INTEGER NOT NULL,
    sha256_manifest TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(lab_id, node_mac, seq)
);

-- leases: single-use task tokens (invariant: one-shot lease consumption).
CREATE TABLE IF NOT EXISTS leases (
    token TEXT PRIMARY KEY, -- single-use UUID
    node_mac TEXT NOT NULL REFERENCES nodes(mac) ON DELETE CASCADE,
    lab_id TEXT NOT NULL REFERENCES labs(id) ON DELETE RESTRICT,
    revision_id TEXT REFERENCES revisions(id) ON DELETE SET NULL,
    mode TEXT NOT NULL CHECK (mode IN ('CAPTURE', 'DEPLOY')),
    state TEXT NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING', 'CONSUMED', 'COMPLETED', 'EXPIRED', 'FAILED')),
    consumed_at TIMESTAMP,
    expires_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_nodes_lab ON nodes(lab_id);
CREATE INDEX IF NOT EXISTS idx_revisions_node ON revisions(node_mac, seq);
CREATE INDEX IF NOT EXISTS idx_leases_node ON leases(node_mac, state);
