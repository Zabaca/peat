-- pgvector lab, phase A: the extension, 5000 rows, exact answers, a function that checks an index against them, an HNSW and an IVFFlat index.
\set ON_ERROR_STOP on
\set QUIET on
\pset tuples_only on
\pset format unaligned
create extension if not exists vector;
select 'RESULT extension', extversion from pg_extension where extname = 'vector';
create table items (id int primary key, v vector(32));
select setseed(0.42);
insert into items select g, (select array_agg(random()::real) from generate_series(1, 32) where g > 0)::vector(32) from generate_series(1, 5000) g;
create table items_ivf as select * from items;
create table queries (qid int primary key, v vector(32));
select setseed(0.7);
insert into queries select g, (select array_agg(random()::real) from generate_series(1, 32) where g > 0)::vector(32) from generate_series(1, 40) g;
-- exact answers, before any index exists
create table truth as
  select q.qid, (select array_agg(id order by d) from (select id, v <-> q.v d from items order by d limit 10) s) ids from queries q;
-- the check: every query through the index (seqscan off), against exact answers computed live with the index off
create function pv_check(tbl text) returns table(avg_recall numeric, min_recall numeric, queries int, fingerprint text, plan text)
language plpgsql as $$
declare r record; got int[]; want int[]; hit int; tot numeric := 0; mn numeric := 1; n int := 0; fp text := ''; p text;
begin
  perform set_config('hnsw.ef_search', '400', true);
  perform set_config('ivfflat.probes', '50', true);
  for r in select qid, v from queries order by qid loop
    perform set_config('enable_seqscan', 'on', true); perform set_config('enable_indexscan', 'off', true); perform set_config('enable_bitmapscan', 'off', true);
    execute format('select array_agg(id order by d) from (select id, v <-> $1 d from %s order by d, id limit 10) s', tbl) into want using r.v;
    perform set_config('enable_seqscan', 'off', true); perform set_config('enable_indexscan', 'on', true);
    execute format('select array_agg(id order by d) from (select id, v <-> $1 d from %s order by v <-> $1 limit 10) s', tbl) into got using r.v;
    select count(*) into hit from unnest(got) x where x = any(want);
    tot := tot + hit / 10.0; mn := least(mn, hit / 10.0); n := n + 1; fp := fp || got::text;
  end loop;
  perform set_config('enable_seqscan', 'off', true);
  for p in execute format('explain (costs off) select id from %s order by v <-> (select v from queries where qid = 1) limit 10', tbl) loop
    if p like '%Index Scan%' then plan := trim(p); end if;
  end loop;
  return query select round(tot / n, 4), mn, n, md5(fp), plan;
end $$;
select 'RESULT precheck truth rows', count(*) from truth;
create index items_hnsw on items using hnsw (v vector_l2_ops) with (m = 16, ef_construction = 64);
create index items_ivf_idx on items_ivf using ivfflat (v vector_l2_ops) with (lists = 50);
-- a table big enough for a parallel HNSW build (the patched HnswParallelBuildMain path), with maintenance_work_mem 256MB: the container's own 64 MiB /dev/shm failed this, a compute's memory-backed one (half its limit) does not
select setseed(0.9);
create table items_big as select g id, (select array_agg(random()::real) from generate_series(1, 32) where g > 0)::vector(32) v from generate_series(1, 100000) g;
alter table items_big add primary key (id);
set maintenance_work_mem = '256MB';
set max_parallel_maintenance_workers = 2;
set client_min_messages = debug1;
create index items_big_hnsw on items_big using hnsw (v vector_l2_ops) with (m = 16, ef_construction = 64);
reset client_min_messages;
select 'RESULT big table bytes / index bytes', pg_table_size('items_big'), pg_relation_size('items_big_hnsw');
