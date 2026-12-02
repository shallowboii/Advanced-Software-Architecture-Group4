BEGIN;

CREATE TABLE IF NOT EXISTS Inventory (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL DEFAULT 0 CHECK (value >= 0)
);

INSERT INTO Inventory (name, value) VALUES
    ('wort', 0),
    ('sweet_wort', 0),
    ('hot_wort', 0),
    ('clarified_wort', 0),
    ('beer', 0)
ON CONFLICT (name) DO NOTHING; -- because this setup will run on every scheduler startup and a conflict just means that the database has the table already

COMMIT;
