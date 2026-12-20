-- migrate:up

-- Release registry: a candidate version rolled out on one dimension and the
-- baseline version it is compared against (concurrent control).
CREATE TABLE releases (
    id                 serial PRIMARY KEY,
    name               text        NOT NULL,
    dimension          text        NOT NULL CHECK (dimension IN ('os_version', 'app_version')),
    version            text        NOT NULL,
    baseline_version   text        NOT NULL,
    status             text        NOT NULL DEFAULT 'rolling_out'
                                   CHECK (status IN ('rolling_out', 'complete', 'halted', 'retired')),
    rollout_started_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (dimension, version)
);

-- Mock commit changelog per release.
CREATE TABLE commits (
    sha           char(40)    PRIMARY KEY,
    release_id    int         NOT NULL REFERENCES releases (id) ON DELETE CASCADE,
    author        text        NOT NULL,
    title         text        NOT NULL,
    body          text        NOT NULL DEFAULT '',
    files_changed text[]      NOT NULL DEFAULT '{}',
    components    text[]      NOT NULL DEFAULT '{}',
    committed_at  timestamptz NOT NULL
);
CREATE INDEX commits_release_idx ON commits (release_id, committed_at DESC);

-- Active and historical regressions. A partial unique index on fingerprint
-- makes "one open ticket per regression" atomic: the triage agent's
-- INSERT ... ON CONFLICT either creates the row or updates the open one.
CREATE TABLE regressions (
    id                uuid             PRIMARY KEY DEFAULT gen_random_uuid(),
    fingerprint       char(64)         NOT NULL,
    parent_id         uuid             REFERENCES regressions (id),
    release_id        int              NOT NULL REFERENCES releases (id),
    metric            text             NOT NULL,
    slice             jsonb            NOT NULL,
    status            text             NOT NULL DEFAULT 'open'
                                       CHECK (status IN ('open', 'resolved', 'suppressed')),
    p_value           double precision NOT NULL,
    q_value           double precision NOT NULL,
    effect_pct        double precision NOT NULL,
    effect_r          double precision NOT NULL,
    baseline_value    double precision NOT NULL,
    candidate_value   double precision NOT NULL,
    n_base            int              NOT NULL,
    n_cand            int              NOT NULL,
    blast_radius      jsonb,
    suspects          jsonb,
    triage_mode       text CHECK (triage_mode IN ('llm', 'heuristic')),
    triage_summary    text,
    issue_number      int,
    issue_url         text,
    first_detected_at timestamptz      NOT NULL DEFAULT now(),
    last_detected_at  timestamptz      NOT NULL DEFAULT now(),
    detection_count   int              NOT NULL DEFAULT 1,
    resolved_at       timestamptz
);
CREATE UNIQUE INDEX regressions_open_fingerprint_uq ON regressions (fingerprint) WHERE status = 'open';
CREATE INDEX regressions_status_idx ON regressions (status, last_detected_at DESC);
CREATE INDEX regressions_release_metric_idx ON regressions (release_id, metric) WHERE status = 'open';

-- Evidence history: one row per detection event attached to a regression.
CREATE TABLE regression_observations (
    id            bigserial        PRIMARY KEY,
    regression_id uuid             NOT NULL REFERENCES regressions (id) ON DELETE CASCADE,
    observed_at   timestamptz      NOT NULL DEFAULT now(),
    window_start  timestamptz      NOT NULL,
    window_end    timestamptz      NOT NULL,
    p_value       double precision NOT NULL,
    q_value       double precision NOT NULL,
    effect_pct    double precision NOT NULL,
    n_base        int              NOT NULL,
    n_cand        int              NOT NULL
);
CREATE INDEX regression_observations_reg_idx ON regression_observations (regression_id, observed_at DESC);

-- Regression engine state: consecutive breaches per test fingerprint.
-- An event is emitted only after N consecutive breaching runs (anti-peeking).
CREATE TABLE detection_state (
    fingerprint          char(64)    PRIMARY KEY,
    release_id           int         NOT NULL REFERENCES releases (id) ON DELETE CASCADE,
    metric               text        NOT NULL,
    slice                jsonb       NOT NULL,
    consecutive_breaches int         NOT NULL DEFAULT 0,
    last_run_at          timestamptz NOT NULL,
    last_breach_at       timestamptz
);

-- One row per engine run, for observability.
CREATE TABLE engine_runs (
    id           bigserial   PRIMARY KEY,
    started_at   timestamptz NOT NULL,
    finished_at  timestamptz NOT NULL,
    window_start timestamptz NOT NULL,
    window_end   timestamptz NOT NULL,
    tests        int         NOT NULL,
    skipped      int         NOT NULL,
    breaches     int         NOT NULL,
    emitted      int         NOT NULL
);

-- migrate:down
DROP TABLE engine_runs;
DROP TABLE detection_state;
DROP TABLE regression_observations;
DROP TABLE regressions;
DROP TABLE commits;
DROP TABLE releases;
