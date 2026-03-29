-- =============================================================
-- MTG Commander Price Alert Pipeline - App Database Schema
-- Runs automatically on first startup via docker-entrypoint-initdb.d
-- =============================================================

-- Watchlist: cards you want to track
CREATE TABLE IF NOT EXISTS watchlist (
    scryfall_id     TEXT PRIMARY KEY,
    card_name       TEXT NOT NULL,
    set_code        TEXT,
    added_at        TIMESTAMP DEFAULT NOW()
);

-- Daily price snapshots
CREATE TABLE IF NOT EXISTS card_prices (
    id              SERIAL PRIMARY KEY,
    scryfall_id     TEXT NOT NULL,
    card_name       TEXT NOT NULL,
    set_code        TEXT,
    price_usd       NUMERIC(10, 2),
    price_usd_foil  NUMERIC(10, 2),
    fetched_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Computed deltas (written by the compute_deltas task)
CREATE TABLE IF NOT EXISTS price_deltas (
    id                  SERIAL PRIMARY KEY,
    scryfall_id         TEXT NOT NULL,
    card_name           TEXT NOT NULL,
    current_price       NUMERIC(10, 2),
    prev_price          NUMERIC(10, 2),
    pct_change_1d       NUMERIC(8, 4),
    avg_price_7d        NUMERIC(10, 2),
    pct_change_vs_7d    NUMERIC(8, 4),
    computed_at         TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Seed the watchlist with Commander staples
INSERT INTO watchlist (scryfall_id, card_name) VALUES
    ('placeholder-rhystic-study',       'Rhystic Study'),
    ('placeholder-smothering-tithe',    'Smothering Tithe'),
    ('placeholder-cyclonic-rift',       'Cyclonic Rift'),
    ('placeholder-dockside-extortionist','Dockside Extortionist'),
    ('placeholder-fierce-guardianship', 'Fierce Guardianship'),
    ('placeholder-mana-crypt',          'Mana Crypt'),
    ('placeholder-jeweled-lotus',       'Jeweled Lotus'),
    ('placeholder-teferi-protection',   'Teferi''s Protection'),
    ('placeholder-demonic-tutor',       'Demonic Tutor'),
    ('placeholder-vampiric-tutor',      'Vampiric Tutor'),
    ('placeholder-esper-sentinel',      'Esper Sentinel'),
    ('placeholder-mystic-remora',       'Mystic Remora'),
    ('placeholder-sensei-top',          'Sensei''s Divining Top'),
    ('placeholder-sol-ring',            'Sol Ring'),
    ('placeholder-mana-drain',          'Mana Drain'),
    ('placeholder-craterhoof',          'Craterhoof Behemoth'),
    ('placeholder-sylvan-library',      'Sylvan Library'),
    ('placeholder-doubling-season',     'Doubling Season'),
    ('placeholder-parallel-lives',      'Parallel Lives'),
    ('placeholder-aura-shards',         'Aura Shards')
ON CONFLICT (scryfall_id) DO NOTHING;
