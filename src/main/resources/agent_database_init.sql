-- ============================================================
-- Akiba Agent Framework — Database Schema
-- ============================================================
-- This file is executed alongside database_init.sql when a new
-- PostgreSQL instance is created.  It defines all tables that
-- the Agent subsystem needs for session persistence, memory
-- storage, graph topology, and human-in-the-loop interaction.
--
-- Design principles:
--   • Idempotent (CREATE TABLE / INDEX IF NOT EXISTS)
--   • Compatible with assert_column_type() defined in database_init.sql
--   • Column/table names follow Akiba naming convention: ^[a-z][a-z0-9_]{0,62}$
-- ============================================================

-- ----------------------------------------------------------
-- 1. agent_sessions
--    The top-level session record.  One session represents a
--    complete agent interaction lifecycle (from creation to
--    completion or suspension).
--
--    lifecycle: policy that controls the agent's lifetime —
--      one_shot (terminal after one task) or standby (parks
--      after the first run and accepts mailbox messages).
--
--    runtime_state: current state in the async scheduler —
--      running | standby | msghandle | cancelling | closed | error.
--      Orthogonal to lifecycle; ERROR is a terminal state used
--      when the agent run crashes (e.g. model service unavailable)
--      so the parent can distinguish "completed cleanly" from
--      "failed and needs recovery" without re-reading the transcript.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_sessions (
    session_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    session_name      TEXT,                          -- optional human-readable label
    status            TEXT NOT NULL DEFAULT 'running' -- mirrors runtime_state for legacy clients
                          CHECK (status IN ('running','standby','msghandle','cancelling','closed','error')),
    binary_id         INTEGER REFERENCES binaries(id)
                          ON DELETE SET NULL
                          ON UPDATE CASCADE,         -- the binary being analyzed (nullable for non-binary sessions)
    module_name       TEXT,                          -- the AkibaModule that owns this session
    model_name        TEXT,                          -- e.g. "gpt-4o", "claude-3-sonnet"
    project_name      TEXT,                          -- Ghidra project bound to this interactive/automated session
    current_program   TEXT,                          -- program inside that project the session is working on
    current_program_id UUID,                         -- identity of that program (survives rename/move)
    program_ids       UUID[] NOT NULL DEFAULT '{}',  -- every program this conversation has touched
    workflow_id       TEXT,                          -- workflow run that spawned this session (null for interactive sessions); children inherit it from their parent
    parent_session_id UUID                           -- self-reference; null for root sessions
                          REFERENCES agent_sessions(session_id)
                          ON DELETE SET NULL
                          ON UPDATE CASCADE,
    lifecycle         TEXT NOT NULL DEFAULT 'one_shot'
                          CHECK (lifecycle IN ('one_shot', 'standby')),
    runtime_state     TEXT NOT NULL DEFAULT 'running'
                          CHECK (runtime_state IN (
                              'running', 'standby', 'msghandle', 'cancelling', 'closed', 'error'
                          )),
    closing_reason    TEXT,                          -- human-readable cause for terminal transitions
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    resumed_at        TIMESTAMPTZ,                   -- last time the session was resumed from suspension
    completed_at      TIMESTAMPTZ,                   -- time the session reached terminal state
    transcript        TEXT                           -- Markdown rendering of the full session transcript
);

SELECT assert_column_type('public', 'agent_sessions', 'session_id',        'uuid');
SELECT assert_column_type('public', 'agent_sessions', 'session_name',      'text');
SELECT assert_column_type('public', 'agent_sessions', 'status',            'text');
SELECT assert_column_type('public', 'agent_sessions', 'binary_id',         'int4');
SELECT assert_column_type('public', 'agent_sessions', 'module_name',       'text');
SELECT assert_column_type('public', 'agent_sessions', 'model_name',        'text');
-- Idempotent migration for instances created before the column existed.
ALTER TABLE agent_sessions ADD COLUMN IF NOT EXISTS current_program TEXT;

SELECT assert_column_type('public', 'agent_sessions', 'project_name',      'text');
-- Idempotent migration for instances created before program identity existed.
ALTER TABLE agent_sessions ADD COLUMN IF NOT EXISTS current_program_id UUID;
ALTER TABLE agent_sessions ADD COLUMN IF NOT EXISTS program_ids UUID[] NOT NULL DEFAULT '{}';

SELECT assert_column_type('public', 'agent_sessions', 'current_program',   'text');
SELECT assert_column_type('public', 'agent_sessions', 'current_program_id', 'uuid');
SELECT assert_column_type('public', 'agent_sessions', 'program_ids',       '_uuid');
SELECT assert_column_type('public', 'agent_sessions', 'workflow_id',       'text');
SELECT assert_column_type('public', 'agent_sessions', 'parent_session_id', 'uuid');
SELECT assert_column_type('public', 'agent_sessions', 'lifecycle',         'text');
SELECT assert_column_type('public', 'agent_sessions', 'runtime_state',     'text');
SELECT assert_column_type('public', 'agent_sessions', 'closing_reason',    'text');
SELECT assert_column_type('public', 'agent_sessions', 'created_at',        'timestamptz');
SELECT assert_column_type('public', 'agent_sessions', 'updated_at',        'timestamptz');
SELECT assert_column_type('public', 'agent_sessions', 'resumed_at',        'timestamptz');
SELECT assert_column_type('public', 'agent_sessions', 'completed_at',      'timestamptz');
SELECT assert_column_type('public', 'agent_sessions', 'transcript',        'text');

CREATE INDEX IF NOT EXISTS idx_agent_sessions_status            ON agent_sessions(status);
CREATE INDEX IF NOT EXISTS idx_agent_sessions_workflow_id        ON agent_sessions(workflow_id) WHERE workflow_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_agent_sessions_binary_id         ON agent_sessions(binary_id);
CREATE INDEX IF NOT EXISTS idx_agent_sessions_module            ON agent_sessions(module_name);
CREATE INDEX IF NOT EXISTS idx_agent_sessions_parent_session    ON agent_sessions(parent_session_id);
CREATE INDEX IF NOT EXISTS idx_agent_sessions_runtime_state     ON agent_sessions(runtime_state);
CREATE INDEX IF NOT EXISTS idx_agent_sessions_parent_state       ON agent_sessions(parent_session_id, runtime_state);
CREATE INDEX IF NOT EXISTS idx_agent_sessions_closing_reason     ON agent_sessions(closing_reason) WHERE closing_reason IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_agent_sessions_lifecycle_status   ON agent_sessions(lifecycle, status);

-- ----------------------------------------------------------
-- 2. agent_messages
--    Stores the full conversation history (user / assistant /
--    system / tool messages) for every session.  This is the
--    backing store for langchain4j's ChatMemory.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_messages (
    message_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id          UUID NOT NULL REFERENCES agent_sessions(session_id)
                            ON DELETE CASCADE ON UPDATE CASCADE,
    message_index       INTEGER NOT NULL,              -- ordinal position within the session
    role                TEXT NOT NULL CHECK (role IN ('system','user','assistant','tool')),
    content             TEXT,                          -- main text content (tool rows: a short reference to the saved output file)
    tool_call_id        TEXT,                          -- correlates a tool response to its call
    tool_name           TEXT,                          -- the name of the tool that was invoked
    tool_call_args      JSONB,                         -- arguments passed to the tool (JSON)
    tool_result         TEXT,                          -- tool output reference: '[tool output saved to <path>]'; full text lives in the file
    token_count         INTEGER,                       -- optional output token usage for this message
    input_token_count   INTEGER,                       -- optional input token usage for the LLM call that produced this message
    cached_input_token_count INTEGER,                  -- optional cached prompt tokens reported for that call
    thinking            TEXT,                          -- the model's reasoning before it answered, kept for the reader
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Databases created before the reasoning/cache columns existed get them here, before the checks.
ALTER TABLE agent_messages ADD COLUMN IF NOT EXISTS thinking TEXT;
ALTER TABLE agent_messages ADD COLUMN IF NOT EXISTS cached_input_token_count INTEGER;

SELECT assert_column_type('public', 'agent_messages', 'message_id',        'int8');
SELECT assert_column_type('public', 'agent_messages', 'session_id',        'uuid');
SELECT assert_column_type('public', 'agent_messages', 'message_index',     'int4');
SELECT assert_column_type('public', 'agent_messages', 'role',              'text');
SELECT assert_column_type('public', 'agent_messages', 'content',           'text');
SELECT assert_column_type('public', 'agent_messages', 'tool_call_id',      'text');
SELECT assert_column_type('public', 'agent_messages', 'tool_name',         'text');
SELECT assert_column_type('public', 'agent_messages', 'tool_call_args',    'jsonb');
SELECT assert_column_type('public', 'agent_messages', 'tool_result',       'text');
SELECT assert_column_type('public', 'agent_messages', 'token_count',       'int4');
SELECT assert_column_type('public', 'agent_messages', 'input_token_count', 'int4');
SELECT assert_column_type('public', 'agent_messages', 'cached_input_token_count', 'int4');
SELECT assert_column_type('public', 'agent_messages', 'thinking',          'text');
SELECT assert_column_type('public', 'agent_messages', 'created_at',        'timestamptz');

CREATE INDEX IF NOT EXISTS idx_agent_messages_session ON agent_messages(session_id, message_index);

-- ----------------------------------------------------------
-- 3. agent_memories
--    Long-term cognitive memory for agents: findings, plans,
--    insights, etc.  These persist across sessions so agents
--    can build up institutional knowledge about a binary.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_memories (
    memory_id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id      UUID REFERENCES agent_sessions(session_id)
                        ON DELETE SET NULL ON UPDATE CASCADE,
    binary_id       INTEGER REFERENCES binaries(id)
                        ON DELETE CASCADE ON UPDATE CASCADE,
    memory_type     TEXT NOT NULL DEFAULT 'finding' -- finding | plan | insight | error | custom
                        CHECK (memory_type IN ('finding','plan','insight','error','custom')),
    scope           TEXT NOT NULL DEFAULT 'session' -- session | binary | global
                        CHECK (scope IN ('session','binary','global')),
    key             TEXT,                          -- optional structured key for lookup
    content         TEXT NOT NULL,                  -- output file path for file* rows; legacy rows keep the snapshot text
    importance      REAL DEFAULT 0.5,              -- 0.0 – 1.0 relevance score
    metadata        JSONB,                         -- arbitrary extra data
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT assert_column_type('public', 'agent_memories', 'memory_id',    'int8');
SELECT assert_column_type('public', 'agent_memories', 'session_id',   'uuid');
SELECT assert_column_type('public', 'agent_memories', 'binary_id',    'int4');
SELECT assert_column_type('public', 'agent_memories', 'memory_type',  'text');
SELECT assert_column_type('public', 'agent_memories', 'scope',        'text');
SELECT assert_column_type('public', 'agent_memories', 'key',          'text');
SELECT assert_column_type('public', 'agent_memories', 'content',      'text');
SELECT assert_column_type('public', 'agent_memories', 'importance',   'float4');
SELECT assert_column_type('public', 'agent_memories', 'metadata',     'jsonb');
SELECT assert_column_type('public', 'agent_memories', 'created_at',   'timestamptz');

CREATE INDEX IF NOT EXISTS idx_agent_memories_session    ON agent_memories(session_id);
CREATE INDEX IF NOT EXISTS idx_agent_memories_binary     ON agent_memories(binary_id);
CREATE INDEX IF NOT EXISTS idx_agent_memories_type_scope ON agent_memories(memory_type, scope);

-- ----------------------------------------------------------
-- 4. agent_tool_calls
--    Audit log of every tool invocation: which tool, what
--    arguments, how long it took, and whether it succeeded.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_tool_calls (
    call_id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id             UUID NOT NULL REFERENCES agent_sessions(session_id)
                               ON DELETE CASCADE ON UPDATE CASCADE,
    message_id             BIGINT REFERENCES agent_messages(message_id)
                               ON DELETE SET NULL ON UPDATE CASCADE,
    node_id                TEXT,                          -- which graph node issued this call
    tool_call_id           TEXT,                          -- provider/framework tool-call id
    tool_name              TEXT NOT NULL,
    tool_args              JSONB,                         -- arguments as JSON
    result_uuid            UUID,                          -- FK-like pointer to agent_tool_call_results.result_uuid
    result_summary         TEXT,                          -- output file path (file* policies); legacy rows keep a truncated result
    result_original_bytes  INTEGER,                       -- bytes of the tool's full output
    result_stored_bytes    INTEGER,                       -- bytes written to the output file (head 300 KiB + tail 700 KiB max)
    result_truncated       BOOLEAN,                       -- true when the output exceeded the file limit and the middle was dropped
    result_sha256          TEXT,
    storage_policy         TEXT,                          -- file | file_head_tail_1000kb (current); full | head_tail_100kb (legacy snapshots)
    success                BOOLEAN NOT NULL DEFAULT true,
    duration_ms            BIGINT,                        -- wall-clock duration in milliseconds
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT assert_column_type('public', 'agent_tool_calls', 'call_id',               'int8');
SELECT assert_column_type('public', 'agent_tool_calls', 'session_id',            'uuid');
SELECT assert_column_type('public', 'agent_tool_calls', 'message_id',            'int8');
SELECT assert_column_type('public', 'agent_tool_calls', 'node_id',               'text');
SELECT assert_column_type('public', 'agent_tool_calls', 'tool_call_id',          'text');
SELECT assert_column_type('public', 'agent_tool_calls', 'tool_name',             'text');
SELECT assert_column_type('public', 'agent_tool_calls', 'tool_args',             'jsonb');
SELECT assert_column_type('public', 'agent_tool_calls', 'result_uuid',           'uuid');
SELECT assert_column_type('public', 'agent_tool_calls', 'result_summary',        'text');
SELECT assert_column_type('public', 'agent_tool_calls', 'result_original_bytes', 'int4');
SELECT assert_column_type('public', 'agent_tool_calls', 'result_stored_bytes',   'int4');
SELECT assert_column_type('public', 'agent_tool_calls', 'result_truncated',      'bool');
SELECT assert_column_type('public', 'agent_tool_calls', 'result_sha256',         'text');
SELECT assert_column_type('public', 'agent_tool_calls', 'storage_policy',        'text');
SELECT assert_column_type('public', 'agent_tool_calls', 'success',               'bool');
SELECT assert_column_type('public', 'agent_tool_calls', 'duration_ms',           'int8');
SELECT assert_column_type('public', 'agent_tool_calls', 'created_at',            'timestamptz');

CREATE INDEX IF NOT EXISTS idx_agent_tool_calls_session      ON agent_tool_calls(session_id);
CREATE INDEX IF NOT EXISTS idx_agent_tool_calls_result_uuid  ON agent_tool_calls(result_uuid);

CREATE TABLE IF NOT EXISTS agent_tool_call_results (
    result_uuid     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    call_id         BIGINT REFERENCES agent_tool_calls(call_id)
                        ON DELETE CASCADE ON UPDATE CASCADE,
    session_id      UUID NOT NULL REFERENCES agent_sessions(session_id)
                        ON DELETE CASCADE ON UPDATE CASCADE,
    message_id      BIGINT REFERENCES agent_messages(message_id)
                        ON DELETE SET NULL ON UPDATE CASCADE,
    tool_call_id    TEXT,
    tool_name       TEXT NOT NULL,
    tool_args       JSONB,
    content         TEXT NOT NULL,
    original_bytes  INTEGER NOT NULL,                -- bytes of the tool's full output
    stored_bytes    INTEGER NOT NULL,                -- bytes written to the output file
    truncated       BOOLEAN NOT NULL DEFAULT false, -- true when the output exceeded the file limit
    sha256          TEXT,
    storage_policy  TEXT NOT NULL DEFAULT 'full',   -- file | file_head_tail_1000kb (current); full (legacy)
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT assert_column_type('public', 'agent_tool_call_results', 'result_uuid',     'uuid');
SELECT assert_column_type('public', 'agent_tool_call_results', 'call_id',         'int8');
SELECT assert_column_type('public', 'agent_tool_call_results', 'session_id',      'uuid');
SELECT assert_column_type('public', 'agent_tool_call_results', 'message_id',      'int8');
SELECT assert_column_type('public', 'agent_tool_call_results', 'tool_call_id',    'text');
SELECT assert_column_type('public', 'agent_tool_call_results', 'tool_name',       'text');
SELECT assert_column_type('public', 'agent_tool_call_results', 'tool_args',       'jsonb');
SELECT assert_column_type('public', 'agent_tool_call_results', 'content',         'text');
SELECT assert_column_type('public', 'agent_tool_call_results', 'original_bytes',  'int4');
SELECT assert_column_type('public', 'agent_tool_call_results', 'stored_bytes',    'int4');
SELECT assert_column_type('public', 'agent_tool_call_results', 'truncated',       'bool');
SELECT assert_column_type('public', 'agent_tool_call_results', 'sha256',          'text');
SELECT assert_column_type('public', 'agent_tool_call_results', 'storage_policy',  'text');
SELECT assert_column_type('public', 'agent_tool_call_results', 'created_at',      'timestamptz');

CREATE INDEX IF NOT EXISTS idx_agent_tool_call_results_session     ON agent_tool_call_results(session_id, created_at);
CREATE INDEX IF NOT EXISTS idx_agent_tool_call_results_session_sha ON agent_tool_call_results(session_id, sha256);
CREATE INDEX IF NOT EXISTS idx_agent_tool_call_results_call_id    ON agent_tool_call_results(call_id);

-- ----------------------------------------------------------
-- 5. agent_session_contexts
--    Four-layer session state:
--      • environment — binary_id, project_path, program_name, etc.
--      • context     — config, ModuleData references
--      • cognitive   — cross-session memories / plans references
--      • conversation— message pointer (handled by agent_messages)
--    Only environment and context are stored here; cognitive and
--    conversation are stored in agent_memories / agent_messages.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_session_contexts (
    session_id      UUID PRIMARY KEY REFERENCES agent_sessions(session_id)
                        ON DELETE CASCADE ON UPDATE CASCADE,
    environment     JSONB NOT NULL DEFAULT '{}',   -- binary_id, project_path, program_name, etc.
    context_config  JSONB NOT NULL DEFAULT '{}',   -- module config, model parameters, etc.
    module_data     JSONB NOT NULL DEFAULT '{}',   -- serialized ModuleData references
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT assert_column_type('public', 'agent_session_contexts', 'session_id',     'uuid');
SELECT assert_column_type('public', 'agent_session_contexts', 'environment',    'jsonb');
SELECT assert_column_type('public', 'agent_session_contexts', 'context_config', 'jsonb');
SELECT assert_column_type('public', 'agent_session_contexts', 'module_data',    'jsonb');
SELECT assert_column_type('public', 'agent_session_contexts', 'updated_at',     'timestamptz');
-- ----------------------------------------------------------
-- 10. agent_human_inputs
--     Pending human-in-the-loop input requests.  When an agent
--     needs human input, a row is inserted here.  The REST API
--     can poll this table to show pending requests, and a
--     subsequent API call updates the row with the human's
--     response.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_human_inputs (
    input_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id      UUID NOT NULL REFERENCES agent_sessions(session_id)
                        ON DELETE CASCADE ON UPDATE CASCADE,
    request_text    TEXT NOT NULL,                   -- the question/prompt shown to the human
    response_text   TEXT,                            -- the human's response (NULL until answered)
    status          TEXT NOT NULL DEFAULT 'pending'  -- pending | answered | cancelled | expired
                        CHECK (status IN ('pending','answered','cancelled','expired')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    answered_at     TIMESTAMPTZ,
    expires_at      TIMESTAMPTZ                     -- optional deadline
);

SELECT assert_column_type('public', 'agent_human_inputs', 'input_id',      'int8');
SELECT assert_column_type('public', 'agent_human_inputs', 'session_id',    'uuid');
SELECT assert_column_type('public', 'agent_human_inputs', 'request_text',  'text');
SELECT assert_column_type('public', 'agent_human_inputs', 'response_text', 'text');
SELECT assert_column_type('public', 'agent_human_inputs', 'status',        'text');
SELECT assert_column_type('public', 'agent_human_inputs', 'created_at',    'timestamptz');
SELECT assert_column_type('public', 'agent_human_inputs', 'answered_at',   'timestamptz');
SELECT assert_column_type('public', 'agent_human_inputs', 'expires_at',    'timestamptz');

CREATE INDEX IF NOT EXISTS idx_agent_human_inputs_session ON agent_human_inputs(session_id);
CREATE INDEX IF NOT EXISTS idx_agent_human_inputs_status  ON agent_human_inputs(status);

-- ----------------------------------------------------------
-- 11. scripts
--     Persistent script storage within a database instance.
--     Each instance tracks its own scripts independently.
--     Note: no user_id FK here — per-instance DBs have no users
--     table; user ownership is tracked at the server level.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS scripts (
    id               SERIAL PRIMARY KEY,
    name             VARCHAR(255) NOT NULL,
    description      TEXT DEFAULT '',
    author           VARCHAR(255) DEFAULT '',
    code             TEXT NOT NULL,
    code_size        INTEGER DEFAULT 0,
    language         VARCHAR(20) DEFAULT 'kotlin',
    output           TEXT,
    output_size      INTEGER DEFAULT 0,
    status           VARCHAR(50) DEFAULT 'pending',
    save_result      BOOLEAN DEFAULT true,
    max_output_size  BIGINT DEFAULT 10485760,
    created_at       TIMESTAMPTZ DEFAULT now(),
    finished_at      TIMESTAMPTZ
);

SELECT assert_column_type('public', 'scripts', 'id',              'int4');
SELECT assert_column_type('public', 'scripts', 'name',            'varchar');
SELECT assert_column_type('public', 'scripts', 'description',     'text');
SELECT assert_column_type('public', 'scripts', 'author',          'varchar');
SELECT assert_column_type('public', 'scripts', 'code',            'text');
SELECT assert_column_type('public', 'scripts', 'code_size',       'int4');
SELECT assert_column_type('public', 'scripts', 'language',        'varchar');
SELECT assert_column_type('public', 'scripts', 'output',          'text');
SELECT assert_column_type('public', 'scripts', 'output_size',     'int4');
SELECT assert_column_type('public', 'scripts', 'status',          'varchar');
SELECT assert_column_type('public', 'scripts', 'save_result',     'bool');
SELECT assert_column_type('public', 'scripts', 'max_output_size', 'int8');
SELECT assert_column_type('public', 'scripts', 'created_at',      'timestamptz');
SELECT assert_column_type('public', 'scripts', 'finished_at',     'timestamptz');

-- ----------------------------------------------------------
-- 12. script_executions
--     Records of individual script runs.  Each execution may
--     target a specific binary_id.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS script_executions (
    id            SERIAL PRIMARY KEY,
    script_id     INTEGER REFERENCES scripts(id) ON DELETE CASCADE,
    binary_id     INTEGER,
    status        VARCHAR(50) DEFAULT 'pending',
    output        TEXT,
    error_message TEXT,
    started_at    TIMESTAMPTZ DEFAULT now(),
    finished_at   TIMESTAMPTZ
);

SELECT assert_column_type('public', 'script_executions', 'id',            'int4');
SELECT assert_column_type('public', 'script_executions', 'script_id',     'int4');
SELECT assert_column_type('public', 'script_executions', 'binary_id',     'int4');
SELECT assert_column_type('public', 'script_executions', 'status',        'varchar');
SELECT assert_column_type('public', 'script_executions', 'output',        'text');
SELECT assert_column_type('public', 'script_executions', 'error_message', 'text');
SELECT assert_column_type('public', 'script_executions', 'started_at',    'timestamptz');
SELECT assert_column_type('public', 'script_executions', 'finished_at',   'timestamptz');

-- ============================================================
-- 13. agent_mailbox_messages
--     Point-to-point asynchronous messages between agent
--     sessions. The schema is intentionally narrow: a body,
--     a kind, an optional related-artifact pointer, and an
--     optional reply pointer. Larger payloads should travel
--     through agent_artifacts and be referenced by id.
--     Lifecycle access control is enforced at the route layer
--     (see MailboxOps.send_message), not in SQL — the schema
--     itself just stores what was sent.
-- ============================================================
CREATE TABLE IF NOT EXISTS agent_mailbox_messages (
    message_id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sender_session_id      UUID NOT NULL REFERENCES agent_sessions(session_id)
                               ON DELETE CASCADE ON UPDATE CASCADE,
    recipient_session_id   UUID NOT NULL REFERENCES agent_sessions(session_id)
                               ON DELETE CASCADE ON UPDATE CASCADE,
    kind                   TEXT NOT NULL DEFAULT 'note'
                               CHECK (kind IN ('note','request','reply','cancel','heartbeat','user-hint')),
    subject                TEXT,
    body                   TEXT NOT NULL,
    related_artifact_id    BIGINT,                       -- soft FK; no ON DELETE to avoid cascade surprises
    in_reply_to_message_id BIGINT,                       -- threading for replies / cancellation chains
    priority               INTEGER NOT NULL DEFAULT 0,   -- higher = delivered first
    read_at                TIMESTAMPTZ,                  -- when drained by recipient
    acked_at               TIMESTAMPTZ,                  -- when recipient explicitly acknowledged
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT assert_column_type('public', 'agent_mailbox_messages', 'message_id',             'int8');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'sender_session_id',      'uuid');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'recipient_session_id',   'uuid');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'kind',                   'text');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'subject',                'text');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'body',                   'text');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'related_artifact_id',    'int8');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'in_reply_to_message_id', 'int8');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'priority',               'int4');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'read_at',                'timestamptz');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'acked_at',               'timestamptz');
SELECT assert_column_type('public', 'agent_mailbox_messages', 'created_at',             'timestamptz');

CREATE INDEX IF NOT EXISTS idx_mailbox_recipient_unread
    ON agent_mailbox_messages(recipient_session_id, read_at, priority DESC, created_at);
CREATE INDEX IF NOT EXISTS idx_mailbox_recipient_created
    ON agent_mailbox_messages(recipient_session_id, created_at);
CREATE INDEX IF NOT EXISTS idx_mailbox_sender
    ON agent_mailbox_messages(sender_session_id, created_at);

-- ============================================================
-- 14. agent_artifacts
--     Named, versioned blobs shared between agents. Each
--     artifact is owned by exactly one session, but can be
--     marked is_public=true so other sessions can read it by
--     name. The version column enables incremental updates
--     without losing the previous blob (for audit / rollback).
-- ============================================================
CREATE TABLE IF NOT EXISTS agent_artifacts (
    artifact_id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_session_id  UUID NOT NULL REFERENCES agent_sessions(session_id)
                          ON DELETE CASCADE ON UPDATE CASCADE,
    name              TEXT NOT NULL,
    version           INTEGER NOT NULL DEFAULT 1 CHECK (version > 0),
    kind              TEXT NOT NULL DEFAULT 'data'
                          CHECK (kind IN ('data','finding','plan','note','code','reference')),
    content           TEXT NOT NULL,
    summary           TEXT,
    metadata          JSONB,
    is_public         BOOLEAN NOT NULL DEFAULT false,
    superseded_by     BIGINT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (owner_session_id, name, version)
);

SELECT assert_column_type('public', 'agent_artifacts', 'artifact_id',      'int8');
SELECT assert_column_type('public', 'agent_artifacts', 'owner_session_id', 'uuid');
SELECT assert_column_type('public', 'agent_artifacts', 'name',             'text');
SELECT assert_column_type('public', 'agent_artifacts', 'version',          'int4');
SELECT assert_column_type('public', 'agent_artifacts', 'kind',             'text');
SELECT assert_column_type('public', 'agent_artifacts', 'content',          'text');
SELECT assert_column_type('public', 'agent_artifacts', 'summary',          'text');
SELECT assert_column_type('public', 'agent_artifacts', 'metadata',         'jsonb');
SELECT assert_column_type('public', 'agent_artifacts', 'is_public',        'bool');
SELECT assert_column_type('public', 'agent_artifacts', 'superseded_by',    'int8');
SELECT assert_column_type('public', 'agent_artifacts', 'created_at',       'timestamptz');

CREATE INDEX IF NOT EXISTS idx_artifacts_owner_name
    ON agent_artifacts(owner_session_id, name, version DESC);
CREATE INDEX IF NOT EXISTS idx_artifacts_public
    ON agent_artifacts(is_public) WHERE is_public = true;


-- ----------------------------------------------------------
-- agent_assets: what an agent is assembled from
--
-- Prompts, iteration strategies, hooks, sub-agent templates, and the profiles that
-- reference them. One table, because they share a lifecycle: written here, referenced by a
-- profile, exported and imported as a unit. A profile keeps its references in `meta`, so
-- its meaning is visible in one row.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS agent_assets (
    asset_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner       TEXT NOT NULL DEFAULT 'akiba',
    kind        TEXT NOT NULL
                  CHECK (kind IN ('profile', 'prompt', 'strategy', 'harness', 'template')),
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    body        TEXT NOT NULL DEFAULT '',
    meta        JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT assert_column_type('public', 'agent_assets', 'asset_id',    'uuid');
SELECT assert_column_type('public', 'agent_assets', 'owner',       'text');
SELECT assert_column_type('public', 'agent_assets', 'kind',        'text');
SELECT assert_column_type('public', 'agent_assets', 'name',        'text');
SELECT assert_column_type('public', 'agent_assets', 'description', 'text');
SELECT assert_column_type('public', 'agent_assets', 'body',        'text');
SELECT assert_column_type('public', 'agent_assets', 'meta',        'jsonb');
SELECT assert_column_type('public', 'agent_assets', 'updated_at',  'timestamptz');

-- Saving by name replaces rather than duplicates: one asset per (owner, kind, name).
CREATE UNIQUE INDEX IF NOT EXISTS idx_agent_assets_name
    ON agent_assets(owner, kind, name);
CREATE INDEX IF NOT EXISTS idx_agent_assets_kind
    ON agent_assets(owner, kind, updated_at DESC);

-- Which profile a conversation runs on; null means the built-in default.
ALTER TABLE agent_sessions ADD COLUMN IF NOT EXISTS profile_id UUID;
SELECT assert_column_type('public', 'agent_sessions', 'profile_id', 'uuid');
