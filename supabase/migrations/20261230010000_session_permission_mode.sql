-- session-manager: per-session file-access permission preset.
--
-- "read-only" exposes inspection only; "workspace-write" (the default) keeps
-- the existing tool behavior. Sessions created before this migration receive
-- the default, so existing chats keep working unchanged.
alter table public.agent_sessions
  add column if not exists permission_mode text not null default 'workspace-write'
  check (permission_mode in ('read-only', 'workspace-write'));
