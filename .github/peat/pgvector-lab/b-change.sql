-- pgvector lab, phase B: more rows into the built indexes, deletes, a vacuum.
\set ON_ERROR_STOP on
\set QUIET on
\pset tuples_only on
\pset format unaligned
-- more rows into the built indexes, and deletes, then a vacuum
insert into items select 5000 + g, (select array_agg(random()::real) from generate_series(1, 32) where g > 0)::vector(32) from generate_series(1, 500) g;
insert into items_ivf select * from items where id > 5000;
delete from items where id <= 200;
delete from items_ivf where id <= 200;
vacuum items, items_ivf;
