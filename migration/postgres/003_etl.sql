-- +goose up
alter table etl.batches
    add column attempt integer not null default 1,
    add column failed_step text,
    add column min_change_id bigint,
    add column max_change_id bigint,
    add column dimension_rows bigint not null default 0;
