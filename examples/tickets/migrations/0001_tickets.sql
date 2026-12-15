-- Issued tickets, one row per seat. The Section actors decide who gets a
-- seat; this table is the box office's separate record of what was issued,
-- so the checks can compare the two. There is deliberately no UNIQUE on
-- (section, seat): a seat sold twice would show up here, not be hidden by
-- a constraint.
CREATE TABLE tickets (
  order_id TEXT NOT NULL,
  section TEXT NOT NULL,
  seat INTEGER NOT NULL,
  buyer TEXT NOT NULL,
  price INTEGER NOT NULL,
  charge_id TEXT NOT NULL,
  issued_ms INTEGER NOT NULL,
  PRIMARY KEY (order_id, section, seat)
);
