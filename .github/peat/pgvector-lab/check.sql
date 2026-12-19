-- pgvector lab: every query through the index against exact answers computed live with the index off.
-- Run with -v label=<text>. Result lines start with RESULT.
\set ON_ERROR_STOP on
\set QUIET on
\pset tuples_only on
\pset format unaligned
set enable_seqscan = off;
select 'RESULT ' || :'label' || ' hnsw  avg_recall/min/queries/fingerprint/plan', * from pv_check('items');
select 'RESULT ' || :'label' || ' ivf   avg_recall/min/queries/fingerprint/plan', * from pv_check('items_ivf');
select 'RESULT ' || :'label' || ' rows items/items_ivf', (select count(*) from items), (select count(*) from items_ivf);
select 'RESULT ' || :'label' || ' index bytes hnsw/ivf', pg_relation_size('items_hnsw'), pg_relation_size('items_ivf_idx');
select 'RESULT ' || :'label' || ' big hnsw avg_recall/min/queries/fingerprint/plan', * from pv_check('items_big');
select 'RESULT ' || :'label' || ' big index bytes', pg_relation_size('items_big_hnsw');
