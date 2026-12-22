create table inbox_event (
  id bigint generated always as identity primary key,
  event_id uuid not null unique,
  aggregate_id varchar(255) not null,
  event_type varchar(255) not null,
  payload jsonb not null,
  status varchar(20) not null default 'PENDING' check (status in ('PENDING', 'PROCESSED', 'FAILED')),
  attempts integer not null default 0,
  next_attempt_at timestamptz not null default now(),
  last_error text,
  received_at timestamptz not null default now(),
  processed_at timestamptz
);

create index inbox_event_unprocessed_idx on inbox_event (aggregate_id, id) where status <> 'PROCESSED';

create index inbox_event_pending_idx on inbox_event (id) where status = 'PENDING';
