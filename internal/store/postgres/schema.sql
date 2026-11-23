-- One row per person per event. The primary key is the deduplication: a
-- second claim for the same pair is a conflict, not a second row.
CREATE TABLE IF NOT EXISTS notified (
    event_id   text        NOT NULL,
    person_id  text        NOT NULL,
    -- false while the claim is held, true once the notification has gone.
    -- The two states are what separate "a worker is working on this" from
    -- "this person has been told", and only the first may ever be taken away
    -- from its holder.
    sent       boolean     NOT NULL DEFAULT false,
    claimed_at timestamptz NOT NULL DEFAULT now(),
    sent_at    timestamptz,
    PRIMARY KEY (event_id, person_id)
);

-- Supports the stale claim sweep, which looks for unsent rows by age. A
-- partial index because settled rows are the overwhelming majority and the
-- sweep never wants them.
CREATE INDEX IF NOT EXISTS notified_unsettled_idx
    ON notified (claimed_at) WHERE NOT sent;
