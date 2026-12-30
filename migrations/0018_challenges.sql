-- Challenge ledger.
--
-- A challenge is one adversarial check of a claim: an approval, a policy
-- verdict, a Refiner job's verification, a release, a dataset, a trading
-- gate.  The challenger records its verdict and what the check cost; the
-- outcome is filled in later, by whoever observes what really happened.
-- Scores (precision, recall, lift, value per compute) are computed from
-- challenges with outcomes, and a challenger earns or loses the right to
-- block only from those scores.
--
-- Additive only: three new tables, no change to existing ones, so an older
-- Conductor image runs unchanged against this schema.
CREATE TABLE IF NOT EXISTS challenges (
    id UUID PRIMARY KEY,
    subject_kind TEXT NOT NULL,
    subject_ref TEXT NOT NULL,
    challenger_id TEXT NOT NULL,
    challenger_version TEXT NOT NULL DEFAULT '',
    claim TEXT NOT NULL,
    verdict TEXT NOT NULL CHECK (verdict IN ('refuted', 'upheld', 'inconclusive')),
    evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    cost JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- SHA-256 of the canonical submitted body, for idempotent retries.
    body_sha256 TEXT NOT NULL,
    recorded_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    outcome TEXT CHECK (outcome IN ('bad', 'good', 'confounded')),
    outcome_detail TEXT,
    outcome_source TEXT,
    outcome_at TIMESTAMPTZ,
    outcome_recorded_by TEXT,
    CHECK ((outcome IS NULL) = (outcome_source IS NULL)),
    CHECK ((outcome IS NULL) = (outcome_at IS NULL))
);

CREATE INDEX IF NOT EXISTS challenges_subject_idx
    ON challenges (subject_kind, subject_ref, created_at DESC);
CREATE INDEX IF NOT EXISTS challenges_challenger_idx
    ON challenges (challenger_id, created_at DESC);
CREATE INDEX IF NOT EXISTS challenges_created_idx
    ON challenges (created_at DESC);
CREATE INDEX IF NOT EXISTS challenges_open_outcome_idx
    ON challenges (subject_kind, created_at)
    WHERE outcome IS NULL;

-- One row per challenger per daily analysis that found new data.
CREATE TABLE IF NOT EXISTS challenger_scores (
    id UUID PRIMARY KEY,
    computed_at TIMESTAMPTZ NOT NULL,
    challenger_id TEXT NOT NULL,
    window_start TIMESTAMPTZ,
    window_end TIMESTAMPTZ NOT NULL,
    rights TEXT NOT NULL CHECK (rights IN ('blocking', 'advisory', 'retired')),
    previous_rights TEXT,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS challenger_scores_challenger_idx
    ON challenger_scores (challenger_id, computed_at DESC);

-- Fitted decision parameters (the approval value ratio V and threshold t*,
-- and later others), with provenance.  Every applied change, revert and
-- bootstrap is a row; the newest applied row per parameter is in force.
CREATE TABLE IF NOT EXISTS decision_parameter_fits (
    id UUID PRIMARY KEY,
    parameter TEXT NOT NULL,
    fitted_at TIMESTAMPTZ NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('bootstrap', 'fit', 'revert')),
    window_start TIMESTAMPTZ,
    window_end TIMESTAMPTZ,
    sample_size BIGINT NOT NULL DEFAULT 0,
    estimate DOUBLE PRECISION NOT NULL,
    interval_low DOUBLE PRECISION,
    interval_high DOUBLE PRECISION,
    applied BOOLEAN NOT NULL,
    previous_value DOUBLE PRECISION,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS decision_parameter_fits_parameter_idx
    ON decision_parameter_fits (parameter, fitted_at DESC);
