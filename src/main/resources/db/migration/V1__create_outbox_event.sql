create table outbox_event (
  id bigint generated always as identity primary key,
  event_id uuid not null unique default gen_random_uuid(),
  aggregate_id varchar(255) not null,
  event_type varchar(255) not null,
  payload jsonb not null,
  status varchar(20) not null default 'PENDING' check (status in ('PENDING', 'PUBLISHED', 'FAILED')),
  attempts integer not null default 0,
  next_attempt_at timestamptz not null default now(),
  last_error text,
  created_at timestamptz not null default now(),
  published_at timestamptz
);

create index outbox_event_unpublished_idx on outbox_event (aggregate_id, id) where status <> 'PUBLISHED';

create index outbox_event_pending_idx on outbox_event (id) where status = 'PENDING';
