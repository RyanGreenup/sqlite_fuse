PRAGMA journal_mode=WAL;

------------------------------------------------------------
-- Folders--------------------------------------------------
------------------------------------------------------------

CREATE TABLE folders (
  id TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
  title TEXT NOT NULL CHECK(length(title) > 0 AND INSTR(title, '/') = 0 AND INSTR(title, X'00') = 0),
  parent_id TEXT,
  user_id TEXT NOT NULL,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (parent_id) REFERENCES folders(id) ON DELETE CASCADE
);
CREATE INDEX idx_folders_user_id ON folders(user_id);
CREATE INDEX idx_folders_parent_id ON folders(parent_id);
-- Composite index for directory listings with user filter (readdir, child counts)
CREATE INDEX idx_folders_parent_user_title ON folders(parent_id, user_id, title);
-- Partial index for root folder listings (optimized for parent_id IS NULL queries)
CREATE INDEX idx_folders_root_user_title ON folders(user_id, title) WHERE parent_id IS NULL;

------------------------------------------------------------
-- Notes----------------------------------------------------
------------------------------------------------------------

CREATE TABLE notes (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL CHECK(length(title) > 0 AND INSTR(title, '/') = 0 AND INSTR(title, X'00') = 0),
    abstract TEXT,
    content TEXT NOT NULL,
    syntax TEXT NOT NULL DEFAULT 'md',
    parent_id TEXT,
    user_id TEXT NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (parent_id) REFERENCES folders(id) ON DELETE CASCADE,
    -- Include syntax to for pandoc sake
    UNIQUE(parent_id, title, syntax)
  );
CREATE INDEX idx_notes_user_id ON notes(user_id);
CREATE INDEX idx_notes_parent_id ON notes(parent_id);
CREATE INDEX idx_notes_syntax ON notes(syntax);
CREATE INDEX idx_notes_updated_at ON notes(updated_at);
CREATE INDEX idx_notes_parent_title ON notes(parent_id, title);
CREATE INDEX idx_notes_parent_updated ON notes(parent_id, updated_at);
CREATE INDEX idx_notes_content ON notes(content IS NULL);
-- Composite index for child count queries (used in rmdir validation)
CREATE INDEX idx_notes_parent_user ON notes(parent_id, user_id);
-- Partial index for root note listings (optimized for parent_id IS NULL queries)
CREATE INDEX idx_notes_root_user_title ON notes(user_id, title) WHERE parent_id IS NULL;

------------------------------------------------------------
-- FTS -----------------------------------------------------
------------------------------------------------------------

  CREATE VIRTUAL TABLE notes_fts USING fts5(
      id UNINDEXED,
      title,
      abstract,
      content,
      user_id UNINDEXED
    )
  /* notes_fts(id,title,abstract,content,user_id) */;
  CREATE TRIGGER notes_fts_insert AFTER INSERT ON notes BEGIN
      INSERT INTO notes_fts(id, title, abstract, content, user_id)
      VALUES (new.id, new.title, new.abstract, new.content, new.user_id);
    END;

CREATE TRIGGER notes_fts_delete AFTER DELETE ON notes BEGIN
    DELETE FROM notes_fts WHERE id = old.id;
END;

CREATE TRIGGER notes_fts_update AFTER UPDATE ON notes BEGIN
    DELETE FROM notes_fts WHERE id = old.id;
    INSERT INTO notes_fts(id, title, abstract, content, user_id)
    VALUES (new.id, new.title, new.abstract, new.content, new.user_id);
END;


------------------------------------------------------------
-- TODO FTS Trigram on Path --------------------------------
------------------------------------------------------------

------------------------------------------------------------
-- History -------------------------------------------------
------------------------------------------------------------

  CREATE TABLE notes_history (
      id TEXT,
      title TEXT NOT NULL,
      abstract TEXT,
      content TEXT NOT NULL,
      syntax TEXT NOT NULL DEFAULT 'md',
      -- Why it was logged
      log_action TEXT CHECK (log_action IN ('DELETE', 'UPDATE')) DEFAULT 'DELETE',
      parent_id TEXT,
      user_id TEXT NOT NULL,
      created_at DATETIME,
      updated_at DATETIME,
      deleted_at DATETIME DEFAULT CURRENT_TIMESTAMP,
      history_id TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16))))
  );
  CREATE INDEX idx_notes_history_user_id ON notes_history(user_id);
  CREATE INDEX idx_notes_history_parent_id ON notes_history(parent_id);
  CREATE INDEX idx_notes_history_deleted_at ON notes_history(deleted_at);
  CREATE INDEX idx_notes_history_id ON notes_history(id);


-- Create (not required, handled by Update and detlete)
-- Read (N/A)
-- Update
 -- Update
CREATE TRIGGER notes_before_update
BEFORE UPDATE ON notes
BEGIN
    -- Copy the old version of the note to notes_history
    INSERT INTO notes_history (id, title, abstract, content, syntax, log_action, parent_id, user_id, created_at, updated_at, deleted_at)
    VALUES (old.id, old.title, old.abstract, old.content, old.syntax, 'UPDATE', old.parent_id, old.user_id, old.created_at, old.updated_at, CURRENT_TIMESTAMP);

    -- Delete older history entries beyond the last 30 for this note where log_action is 'UPDATE'
    DELETE FROM notes_history
    WHERE id = old.id
    AND log_action = 'UPDATE'
    AND history_id NOT IN (
        SELECT history_id FROM notes_history
        WHERE id = old.id
        AND log_action = 'UPDATE'
        ORDER BY deleted_at DESC
        LIMIT 30
    );
END;

-- Delete
CREATE TRIGGER notes_before_delete
BEFORE DELETE ON notes
BEGIN
    -- Copy the note being deleted to notes_history
    INSERT INTO notes_history (id, title, abstract, content, syntax, log_action, parent_id, user_id, created_at, updated_at, deleted_at)
    VALUES (old.id, old.title, old.abstract, old.content, old.syntax, 'DELETE', old.parent_id, old.user_id, old.created_at, old.updated_at, CURRENT_TIMESTAMP);

    -- Delete older history entries beyond the last 15 for this note where log_action is 'DELETE'
    DELETE FROM notes_history
    WHERE id = old.id
    AND log_action = 'DELETE'
    AND history_id NOT IN (
        SELECT history_id FROM notes_history
        WHERE id = old.id
        AND log_action = 'DELETE'
        ORDER BY deleted_at DESC
        LIMIT 15
    );
END;

------------------------------------------------------------
-- Views ---------------------------------------------------
------------------------------------------------------------

CREATE VIEW v_folder_id_path_mapping AS
WITH RECURSIVE folder_path AS (
    -- Base case: root folders (folders with no parent)
    SELECT
        id,
        title,
        parent_id,
        user_id,
        title AS path
    FROM folders
    WHERE parent_id IS NULL

    UNION ALL

    -- Recursive case: build path for nested folders
    SELECT
        f.id,
        f.title,
        f.parent_id,
        f.user_id,
        fp.path || '/' || f.title AS path
    FROM folders f
    INNER JOIN folder_path fp ON f.parent_id = fp.id
)
SELECT
    id,
    title,
    parent_id,
    user_id,
    path AS full_path
FROM folder_path;

CREATE VIEW v_note_id_path_mapping AS
WITH RECURSIVE folder_path AS (
    -- Base case: root folders (folders with no parent)
    SELECT
        id,
        title,
        parent_id,
        user_id,
        title AS path
    FROM folders
    WHERE parent_id IS NULL

    UNION ALL

    -- Recursive case: build path for nested folders
    SELECT
        f.id,
        f.title,
        f.parent_id,
        f.user_id,
        fp.path || '/' || f.title AS path
    FROM folders f
    INNER JOIN folder_path fp ON f.parent_id = fp.id
)
SELECT
    n.id,
    n.title,
    n.syntax,
    n.user_id,
    CASE
        WHEN n.parent_id IS NULL THEN n.title || '.' || n.syntax
        ELSE fp.path || '/' || n.title || '.' || n.syntax
    END AS full_path
FROM notes n
LEFT JOIN folder_path fp ON n.parent_id = fp.id;

