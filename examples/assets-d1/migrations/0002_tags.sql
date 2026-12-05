ALTER TABLE notes ADD COLUMN tag TEXT;
INSERT INTO notes (body, tag) VALUES ('welcome', 'seed');
