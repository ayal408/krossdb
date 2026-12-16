ALTER TABLE widgets ADD COLUMN quantity INTEGER NOT NULL DEFAULT 0;
CREATE INDEX ix_widgets_name ON widgets (name);
