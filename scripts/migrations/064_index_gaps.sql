-- What the index leaves out, so that it can be said.
-- Per Notion page: whether blocks lie deeper than the index reads (too_deep), and the headings
-- with no text under them (bare_headings), which are in no piece, and which edit of the page
-- the two were read from (gaps_edited_time). NULL, or another edit than the one stored, is not
-- known: the next nightly run reads such a page once more, and embeds nothing for it.
-- Per source, from its last run that ended: how many pages or files could not be read (failed)
-- or were left out for the budget or the content limit (deferred), how many files are of a kind
-- that is not read (unread_files), and when a run last met more than one source may hold
-- (too_large_at). NULL is not known.
-- The release before this one works beside it: it neither reads nor writes the columns, and
-- the facts of a page it stores after an edit are of an older one, so they are not believed.
-- Run as the owner role, after 063. Safe to run more than once.

ALTER TABLE knowledge_pages ADD COLUMN IF NOT EXISTS too_deep boolean;
ALTER TABLE knowledge_pages ADD COLUMN IF NOT EXISTS bare_headings text[];
ALTER TABLE knowledge_pages ADD COLUMN IF NOT EXISTS gaps_edited_time text;

ALTER TABLE knowledge_reads ADD COLUMN IF NOT EXISTS failed integer;
ALTER TABLE knowledge_reads ADD COLUMN IF NOT EXISTS deferred integer;
ALTER TABLE knowledge_reads ADD COLUMN IF NOT EXISTS too_large_at timestamptz;
ALTER TABLE knowledge_reads ADD COLUMN IF NOT EXISTS unread_files integer;

INSERT INTO schema_migrations (version) VALUES ('064') ON CONFLICT DO NOTHING;
