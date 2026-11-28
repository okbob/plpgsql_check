load 'plpgsql';
create extension if not exists plpgsql_check;
set client_min_messages to notice;

set plpgsql_check.regress_test_mode = true;

create table zero_columns();

create function assign_empty_tupdesc() returns int as $$
declare
  v int;
begin
  select * from zero_columns into v;
  execute 'select * from zero_columns' into v;
  return v;
end;
$$ language plpgsql;

select * from plpgsql_check_function('assign_empty_tupdesc()');

drop function assign_empty_tupdesc();
drop table zero_columns;


create function public.int_eq(int, int) returns bool as $$
  select $1 = $2;
$$ language sql;

create operator public.=== (
  leftarg = int, rightarg = int, procedure = public.int_eq
);

create function use_custom_operator() returns bool as $$
begin
  return 1 operator(public.===) 2;
end;
$$ language plpgsql;

select type, schema, name, params from plpgsql_show_dependency_tb('use_custom_operator()');

drop function use_custom_operator();
drop function public.int_eq cascade;


create function tracked_const_oob() returns void as $$
declare
  str text;
  res int;
begin
  -- assign a string constant, so the strconstvars array is allocated
  str := 'constant';

  -- the dynamic query has much more params than the function has datums
  execute 'select $40'
     into res
    using 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
          11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
          21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
          31, 32, 33, 34, 35, 36, 37, 38, 39, 'x'::text;

  raise notice '%, %', str, res;
end;
$$ language plpgsql;

select * from plpgsql_check_function('tracked_const_oob()');

drop function tracked_const_oob();


create table returned_expr_tab(a int);

create function returned_expr_null_node() returns setof refcursor as $$
begin
  return query select a::text::refcursor from returned_expr_tab;
end;
$$ language plpgsql;

select * from plpgsql_check_function('returned_expr_null_node()',
                                     compatibility_warnings => true);

drop function returned_expr_null_node();
drop table returned_expr_tab;


create table rvalue_tab(a int);

create function rvalue_null_node() returns void as $$
declare
  c refcursor;
begin
  c := (select a::text::refcursor from rvalue_tab limit 1);
  raise notice '%', c;
end;
$$ language plpgsql;

select * from plpgsql_check_function('rvalue_null_node()',
                                     compatibility_warnings => true);

drop function rvalue_null_node();
drop table rvalue_tab;


create table assert_column_tab(a int);

create function pragma_assert_column() returns void as $$
declare
  tname text default 'assert_column_tab';
begin
  -- ASSERT-COLUMN expects two variables, only one is passed
  perform plpgsql_check_pragma('assert-column: tname');
  raise notice '%', tname;
end;
$$ language plpgsql;

select * from plpgsql_check_function('pragma_assert_column()');

drop function pragma_assert_column();
drop table assert_column_tab;


create function pragma_sequence_prefix() returns void as $$
begin
  -- 6 chars long pragma name, the sequence handler reads 3 chars behind
  -- the end of the string
  perform plpgsql_check_pragma('SEQUEN');
end;
$$ language plpgsql;

select * from plpgsql_check_function('pragma_sequence_prefix()');

drop function pragma_sequence_prefix();

create function pragma_sequence_misdispatch() returns void as $$
begin
  perform plpgsql_check_pragma('SEQUENCE_FOO');
end;
$$ language plpgsql;

select * from plpgsql_check_function('pragma_sequence_misdispatch()');


drop function pragma_sequence_misdispatch();


create function profiled_function() returns int as $$
begin
  return 1;
end;
$$ language plpgsql;


set plpgsql_check.profiler to on;

begin;
select profiled_function();
select plpgsql_profiler_reset_all();
commit;

set plpgsql_check.profiler to off;

drop function profiled_function();


do $$
declare
  src text := '';
begin
  for i in 1..3000 loop
    src := src || 'perform 1;';
  end loop;

  execute format('create or replace function too_many_statements() returns void as $q$
begin
  if false then
    %s
  end if;
end $q$ language plpgsql', src);
end;
$$;


set plpgsql_check.profiler to off;

drop function too_many_statements();


create function dynamic_query_with_params(p int) returns void as $$
begin
  execute 'select 1 where $1 > 0' using p;
end;
$$ language plpgsql;

set plpgsql_check.profiler to on;

select dynamic_query_with_params(1);

set plpgsql_check.profiler to off;

drop function dynamic_query_with_params(int);


create function case_over_record() returns int as $$
declare
  r record;
begin
  case r
    when null then return 1;
    else return 2;
  end case;
end;
$$ language plpgsql;

select * from plpgsql_check_function('case_over_record()');

drop function case_over_record();


create table dynsql_tab(a int);

create function dynamic_sql_forms(tname text) returns void as $$
declare
  query text;
begin
  execute 'select * from dynsql_tab';
  execute format('select * from %I', tname);
  query := 'select * from ' || quote_ident(tname);
  execute query;
end;
$$ language plpgsql;

select * from plpgsql_check_function('dynamic_sql_forms(text)',
                                     all_warnings => true);

drop function dynamic_sql_forms(text);
drop table dynsql_tab;


create function uninitialized_is_mp(v text) returns void as $$
begin
  -- the %L placeholder makes the query non constant, so it is checked in a
  -- subtransaction, and the check fails because the table does not exist
  execute format('select * from missing_table where a = %L', v);
end;
$$ language plpgsql;

select * from plpgsql_check_function('uninitialized_is_mp(text)',
                                     all_warnings => true);

drop function uninitialized_is_mp(text);

create table traced_tab(a int);
insert into traced_tab values(1);

create or replace function traced_trg_func() returns trigger as $$
begin
  return old;
end;
$$ language plpgsql;

create trigger traced_trg before delete on traced_tab
  for each row execute procedure traced_trg_func();

set plpgsql_check.enable_tracer to on;
set plpgsql_check.tracer to on;
set plpgsql_check.tracer_test_mode to true;

delete from traced_tab;

set plpgsql_check.tracer to off;
set plpgsql_check.enable_tracer to off;

drop table traced_tab cascade;
drop function traced_trg_func();


create function failing_assert() returns void as $$
declare
  r record;
begin
  select 1 as x into r;
  -- the reference to a record field creates a RECFIELD datum
  assert r.x = 1;
end;
$$ language plpgsql;

set plpgsql_check.enable_tracer to on;
set plpgsql_check.tracer to on;
set plpgsql_check.trace_assert to on;
set plpgsql_check.tracer_test_mode to true;

select failing_assert();

set plpgsql_check.trace_assert to off;
set plpgsql_check.tracer to off;
set plpgsql_check.enable_tracer to off;

drop function failing_assert();


create function dynamic_record_param() returns setof record as $$
begin
  -- the 12th USING argument is a record, so the tuple descriptor of the
  -- returned unpinned record is deduced from the param
  return query execute 'select $12'
                 using 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, row(1, 2);
end;
$$ language plpgsql;

select * from plpgsql_check_function('dynamic_record_param()');

drop function dynamic_record_param();


create function polymorphic_out_first(out b anyelement, a anyelement) as $$
begin
  b := a;
end;
$$ language plpgsql;

create function call_polymorphic_out_first() returns void as $$
declare
  arg record;
  res record;
begin
  select 1 as x, 2 as y into arg;
  res := polymorphic_out_first(arg);
  raise notice '%', res;
end;
$$ language plpgsql;

select * from plpgsql_check_function('call_polymorphic_out_first()');

drop function call_polymorphic_out_first();
drop function polymorphic_out_first(anyelement);


create function memsafety_profiled_fx() returns int as $$
begin
  return 1;
end;
$$ language plpgsql;

set plpgsql_check.profiler to on;

begin;
select memsafety_profiled_fx();
select plpgsql_profiler_reset_all();
select memsafety_profiled_fx();
select plpgsql_profiler_reset_all();
commit;

begin;
select memsafety_profiled_fx();
select plpgsql_profiler_reset_all();
rollback;

set plpgsql_check.profiler to off;

drop function memsafety_profiled_fx();


create table memsafety_pt(a int);

create function memsafety_pragma_tokens() returns void as $$
declare r record;
begin
  -- "(", ")", ",", "[" and "]" are one character tokens
  perform plpgsql_check_pragma('table: memsafety_pt1(a int, b numeric(10,2), c int[])');
  perform plpgsql_check_pragma('table: memsafety_pt2(like memsafety_pt)');
  for r in execute 'select * from memsafety_pt1' loop
    raise notice '%', r.b;
  end loop;
  for r in execute 'select * from memsafety_pt2' loop
    raise notice '%', r.a;
  end loop;
end;
$$ language plpgsql;

select * from plpgsql_check_function('memsafety_pragma_tokens()');

drop function memsafety_pragma_tokens();
drop table memsafety_pt;


create function memsafety_format_pct() returns void as $$
begin
  raise notice '%', format('abc%');
end;
$$ language plpgsql;

select * from plpgsql_check_function('memsafety_format_pct()');

drop function memsafety_format_pct();

create function memsafety_format_pct2() returns void as $$
begin
  raise notice '%', format('abc%', 1);
end;
$$ language plpgsql;

select * from plpgsql_check_function('memsafety_format_pct2()');

drop function memsafety_format_pct2();


create function memsafety_nextval_missing_rel() returns void as $$
begin
  perform nextval('4294967000'::regclass);
end;
$$ language plpgsql;

select * from plpgsql_check_function('memsafety_nextval_missing_rel()');

drop function memsafety_nextval_missing_rel();

create type memsafety_ct as (a int, b int);

create function memsafety_case_composite() returns void as $$
declare v memsafety_ct;
begin
  v := row(1,2)::memsafety_ct;
  case v
    when row(1,2)::memsafety_ct then raise notice 'one';
    else raise notice 'other';
  end case;
end;
$$ language plpgsql;

select * from plpgsql_check_function('memsafety_case_composite()');

select memsafety_case_composite();

drop function memsafety_case_composite();
drop type memsafety_ct;

-- the constant is assigned in a branch, so it must not be used afterwards
create or replace function repro02_stale_const(flag bool) returns void as $$
declare
  s text;
begin
  if flag then
    s := 'select * from repro02_missing';
  end if;

  execute s;
end;
$$ language plpgsql;

select * from plpgsql_check_function('repro02_stale_const(bool)');

-- control: an unconditional assignment really is a constant and must be used
create or replace function repro02_live_const() returns void as $$
declare
  s text;
begin
  s := 'select * from repro02_missing';

  execute s;
end;
$$ language plpgsql;

select * from plpgsql_check_function('repro02_live_const()');

drop function repro02_stale_const(bool);
drop function repro02_live_const();

set plpgsql_check.enable_tracer to on;
set plpgsql_check.tracer to on;
set plpgsql_check.tracer_test_mode to true;
set plpgsql_check.tracer_verbosity to verbose;
set client_min_messages to notice;

-- the OUT parameters of a function are collected into an (unnamed) row datum,
-- and RETURN traces that datum
create or replace function repro03_out_params(out a int, out b text) as $$
begin
  a := 1;
  b := 'x';
  return;
end;
$$ language plpgsql;

select * from repro03_out_params();

set plpgsql_check.tracer to off;
set plpgsql_check.enable_tracer to off;

drop function repro03_out_params();

create or replace function repro04_tracked_const() returns void as $$
declare
  str text;
  res int;
begin
  str := 'constant';

  execute 'select $40'
     into res
    using 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
          11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
          21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
          31, 32, 33, 34, 35, 36, 37, 38, 39, 40;

  raise notice '%, %', str, res;
end;
$$ language plpgsql;

select * from plpgsql_check_function('repro04_tracked_const()');

create or replace function repro04_tracked_const() returns void as $$
declare
  str text;
  res int;
begin
  str := 'constant';

  execute 'select $41'
     into res
    using 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
          11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
          21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
          31, 32, 33, 34, 35, 36, 37, 38, 39, 40;

  raise notice '%, %', str, res;
end;
$$ language plpgsql;

select * from plpgsql_check_function('repro04_tracked_const()');


-- (b) param_get_desc(): the tuple descriptor of the unpinned record returned by
--     the dynamic query is deduced from a high numbered parameter
create or replace function repro04_param_desc() returns setof record as $$
begin
  return query execute 'select $40'
                 using 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                       11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
                       21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
                       31, 32, 33, 34, 35, 36, 37, 38, 39, row(1, 2);
end;
$$ language plpgsql;

select * from plpgsql_check_function('repro04_param_desc()');

-- (c) plpgsql_check_assign_tupdesc_dno(): a query with no output column at all
create table repro04_zero_columns();

create or replace function repro04_empty_tupdesc() returns int as $$
declare
  v int;
begin
  select * from repro04_zero_columns into v;
  execute 'select * from repro04_zero_columns' into v;
  return v;
end;
$$ language plpgsql;

select * from plpgsql_check_function('repro04_empty_tupdesc()');

drop function repro04_tracked_const();
drop function repro04_param_desc();
drop function repro04_empty_tupdesc();
drop table repro04_zero_columns;

set plpgsql_check.profiler to on;
set plpgsql_check.use_lxcache to on;

create or replace function repro07_ok() returns int as $$
begin
  return 1;
end;
$$ language plpgsql;

create or replace function repro07_err() returns int as $$
begin
  raise exception 'boom';
end;
$$ language plpgsql;

-- control: an aborted function with no lxcache from an earlier call is fine
begin;
  select repro07_err();
commit;

-- the successful call creates the lxcache, the failing one leaves an execution
-- context behind, and the cleanup of that context re-enters get_lxcache()
begin;
  select repro07_ok();
  select repro07_err();
commit;

select 'survived' as result;

-- the same happens on an explicit ROLLBACK
begin;
  select repro07_ok();
  select repro07_err();
rollback;

select 'survived' as result;

set plpgsql_check.profiler to off;

drop function if exists repro07_ok();
drop function if exists repro07_err();


CREATE SCHEMA IF NOT EXISTS repro01;
SET search_path = repro01, public;

CREATE TABLE t_b (a int);

-- The EXECUTE records t_b into cstate_dynsql.rel_oids, which is then thrown
-- away.  The static PERFORM records the very same OID again, this time into
-- the caller's cstate->rel_oids.
CREATE FUNCTION f_dup() RETURNS void AS $$
BEGIN
  EXECUTE 'select * from repro01.t_b';
  PERFORM * FROM repro01.t_b;
END
$$ LANGUAGE plpgsql;

\echo '### Finding 1: duplicate RELATION dependency (expect 1 row, bug yields 2)'
SELECT type, schema, name FROM plpgsql_show_dependency_tb('repro01.f_dup()')
ORDER BY type, name;

\echo '### Same query, counted:'
SELECT count(*) AS relation_rows_for_t_b
  FROM plpgsql_show_dependency_tb('repro01.f_dup()')
 WHERE type = 'RELATION' AND name = 't_b';

-- Control: the purely static equivalent reports the relation exactly once.
CREATE FUNCTION f_static() RETURNS void AS $$
BEGIN
  PERFORM * FROM repro01.t_b;
  PERFORM * FROM repro01.t_b;
END
$$ LANGUAGE plpgsql;

\echo '### Control: static-only function reports t_b once'
SELECT count(*) AS relation_rows_for_t_b
  FROM plpgsql_show_dependency_tb('repro01.f_static()')
 WHERE type = 'RELATION' AND name = 't_b';

DROP SCHEMA repro01 CASCADE;



CREATE SCHEMA IF NOT EXISTS repro04;
SET search_path = repro04, public;

SET plpgsql_check.tracer_test_mode = true;
SET plpgsql_check.tracer = on;
SET plpgsql_check.tracer_verbosity = verbose;
SET client_min_messages = error;   -- silence the trace output itself

-- (1) exception at maximum depth, EMPTY handler: nothing inside the handler
--     calls stmt_beg, so the stack is only unwound by stmt_end of the block.
CREATE FUNCTION f_empty_handler() RETURNS int AS $$
DECLARE x int := 0;
BEGIN
  FOR i IN 1..3 LOOP
    BEGIN
      RAISE EXCEPTION 'boom';
    EXCEPTION WHEN others THEN
    END;
  END LOOP;
  RETURN x;
END $$ LANGUAGE plpgsql;

-- (2) nested handlers, each re-raising: unwinds several levels per stmt_beg.
CREATE FUNCTION f_nested_reraise() RETURNS int AS $$
BEGIN
  BEGIN
    BEGIN
      RAISE EXCEPTION 'inner';
    EXCEPTION WHEN others THEN
      RAISE EXCEPTION 'middle';
    END;
  EXCEPTION WHEN others THEN
    PERFORM 1;
  END;
  RETURN 1;
END $$ LANGUAGE plpgsql;

-- (3) exception thrown from deep inside loops and caught at the very top.
CREATE FUNCTION f_deep_escape() RETURNS int AS $$
DECLARE j int;
BEGIN
  BEGIN
    FOR i IN 1..2 LOOP
      FOREACH j IN ARRAY ARRAY[1,2] LOOP
        WHILE true LOOP
          IF j = 2 THEN
            RAISE EXCEPTION 'deep';
          END IF;
          EXIT;
        END LOOP;
      END LOOP;
    END LOOP;
  EXCEPTION WHEN others THEN
    RETURN -1;
  END;
  RETURN 0;
END $$ LANGUAGE plpgsql;

-- (4) handler whose FIRST statement is itself a block (repair path must match
--     the block's parent, not the failing statement's parent).
CREATE FUNCTION f_handler_block() RETURNS int AS $$
BEGIN
  BEGIN
    BEGIN
      RAISE EXCEPTION 'x';
    EXCEPTION WHEN others THEN
      BEGIN
        PERFORM 1;
      END;
    END;
  END;
  RETURN 1;
END $$ LANGUAGE plpgsql;

-- (5) repeated entry/exit so any leaked stack slot accumulates across calls.
CREATE FUNCTION f_repeat() RETURNS int AS $$
DECLARE n int := 0;
BEGIN
  FOR i IN 1..50 LOOP
    BEGIN
      BEGIN
        RAISE EXCEPTION 'e%', i;
      EXCEPTION WHEN others THEN
      END;
      n := n + 1;
    EXCEPTION WHEN others THEN
      n := n - 1;
    END;
  END LOOP;
  RETURN n;
END $$ LANGUAGE plpgsql;

-- (6) exception crossing a function boundary (separate plugin_info per estate).
CREATE FUNCTION f_callee() RETURNS int AS $$
BEGIN
  BEGIN
    RAISE EXCEPTION 'from callee';
  END;
END $$ LANGUAGE plpgsql;

CREATE FUNCTION f_caller() RETURNS int AS $$
BEGIN
  BEGIN
    FOR i IN 1..2 LOOP
      PERFORM f_callee();
    END LOOP;
  EXCEPTION WHEN others THEN
    RETURN -1;
  END;
  RETURN 0;
END $$ LANGUAGE plpgsql;

RESET client_min_messages;
\echo '### Driving stmt_beg/stmt_end imbalance patterns under the tracer'
SET client_min_messages = error;

SELECT f_empty_handler();
SELECT f_nested_reraise();
SELECT f_deep_escape();
SELECT f_handler_block();
SELECT f_repeat();
SELECT f_caller();

-- run them all again, now with the profiler also attached (two active plugins,
-- which additionally exercises the duplicated palloc in func_setup)
SET plpgsql_check.profiler = on;
SELECT f_empty_handler();
SELECT f_nested_reraise();
SELECT f_deep_escape();
SELECT f_handler_block();
SELECT f_repeat();
SELECT f_caller();

RESET client_min_messages;
\echo '### Survived: no assertion failure and the backend is still alive'
SELECT 'still alive' AS status;

DROP SCHEMA repro04 CASCADE;

SELECT format('%2$s', 'a');

CREATE OR REPLACE FUNCTION repro05_a() RETURNS void AS $$
BEGIN
    RAISE NOTICE '%', format('%2$s', 'a');
END
$$ LANGUAGE plpgsql;

-- buggy: reports nothing
-- correct: error:22023:...:RAISE:too few arguments for format()
SELECT * FROM plpgsql_check_function('repro05_a()');

-- for comparison, the same mistake without an explicit position IS reported
CREATE OR REPLACE FUNCTION repro05_a2() RETURNS void AS $$
BEGIN
    RAISE NOTICE '%', format('%s %s', 'a');
END
$$ LANGUAGE plpgsql;

SELECT * FROM plpgsql_check_function('repro05_a2()');

----------------------------------------------------------------------
-- part B: missed SQL-injection warning
----------------------------------------------------------------------

CREATE OR REPLACE FUNCTION repro05_b(p text) RETURNS void AS $$
BEGIN
    EXECUTE format('SELECT %1$s', p);
END
$$ LANGUAGE plpgsql;

-- buggy: reports nothing
-- correct: security:00000:...:EXECUTE:text type variable is not sanitized
SELECT * FROM plpgsql_check_function('repro05_b(text)', security_warnings => true);

-- for comparison, the same code without an explicit position IS reported
CREATE OR REPLACE FUNCTION repro05_b2(p text) RETURNS void AS $$
BEGIN
    EXECUTE format('SELECT %s', p);
END
$$ LANGUAGE plpgsql;

SELECT * FROM plpgsql_check_function('repro05_b2(text)', security_warnings => true);


DROP SEQUENCE IF EXISTS repro02_seq;
CREATE SEQUENCE repro02_seq;

-- 1st call returns a valid query, every later call returns NULL
CREATE OR REPLACE FUNCTION repro02_gen() RETURNS text AS $$
BEGIN
    IF nextval('repro02_seq') = 1 THEN
        RETURN 'SELECT 1';
    ELSE
        RETURN NULL;
    END IF;
END
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION repro02_run() RETURNS void AS $$
BEGIN
    EXECUTE repro02_gen();
END
$$ LANGUAGE plpgsql;

-- PGC_USERSET
SET plpgsql_check.profiler = on;

-- boom
SELECT repro02_run();

SET plpgsql_check.profiler = off;


DROP SEQUENCE IF EXISTS repro03_seq;
CREATE SEQUENCE repro03_seq;

----------------------------------------------------------------------
-- part A: the side effect of the query-text expression happens twice
----------------------------------------------------------------------

CREATE OR REPLACE FUNCTION repro03_gen() RETURNS text AS $$
BEGIN
    PERFORM nextval('repro03_seq');
    RETURN 'SELECT 1';
END
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION repro03_run() RETURNS void AS $$
BEGIN
    EXECUTE repro03_gen();
END
$$ LANGUAGE plpgsql;

SET plpgsql_check.profiler = off;
SELECT setval('repro03_seq', 1, false);
SELECT repro03_run();
-- correct: 1
SELECT currval('repro03_seq') AS "nextval calls with profiler off";

SET plpgsql_check.profiler = on;
SELECT setval('repro03_seq', 1, false);
SELECT repro03_run();
-- buggy: 2 - the profiler evaluated repro03_gen() a second time
SELECT currval('repro03_seq') AS "nextval calls with profiler on";


-- Use-after-free and NULL-pointer dereference in prepare_plan()'s retry loop.
CREATE TABLE uaf_t (a int);

CREATE FUNCTION uaf_f() RETURNS int LANGUAGE plpgsql AS $$
DECLARE
  v int;
BEGIN
  SELECT count(*) INTO v FROM uaf_t;
  RETURN v;
END;
$$;

-- Execute the function so PL/pgSQL caches its run-time plan in expr->plan.
SELECT uaf_f();

-- Invalidate that cached plan with ordinary DDL.
ALTER TABLE uaf_t ADD COLUMN b int;

-- should not crash
SELECT count(*) >= 0
     FROM plpgsql_check_function('uaf_f()');

DROP TABLE uaf_t;
DROP FUNCTION uaf_f;

CREATE TABLE tt_tab (a int);

CREATE FUNCTION tt_trg()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RETURN NULL;
END;
$$;

DO $$
BEGIN
  PERFORM *
     FROM plpgsql_check_function('tt_trg()', 'tt_tab',
                                 oldtable => 'dup', newtable => 'dup');
EXCEPTION WHEN OTHERS THEN
  -- A clean error is the fixed behaviour; we only require that the backend
  -- did not crash.
  NULL;
END;
$$;

DROP TABLE IF EXISTS tt_tab;
DROP FUNCTION tt_trg();

CREATE TYPE empty_comp AS ();

CREATE FUNCTION oob_if() RETURNS int LANGUAGE plpgsql AS $$
DECLARE
  r empty_comp;
BEGIN
  IF r THEN
    RETURN 1;
  END IF;
  RETURN 0;
END;
$$;

CREATE FUNCTION oob_ret() RETURNS int LANGUAGE plpgsql AS $$
DECLARE
  r empty_comp;
BEGIN
  RETURN (r);
END;
$$;

SELECT * FROM plpgsql_check_function('oob_if()', fatal_errors => false);
SELECT * FROM plpgsql_check_function('oob_ret()', fatal_errors => false);

DROP FUNCTION oob_if;
DROP FUNCTION oob_ret;

DROP TYPE empty_comp;

-- FETCH from a cursor opened by OPEN ... FOR EXECUTE ... USING has to
-- check the dynamic query with USING expressions as its parameters, not
-- PL/pgSQL variables (the parameter number used to be used as a datum
-- number, reading past the end of the datums array)
CREATE FUNCTION dyncur_fetch_01() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  c refcursor;
  r record;
BEGIN
  OPEN c FOR EXECUTE 'SELECT $10' USING 1, 2, 3, 4, 5, 6, 7, 8, 9, row(1, 2);
  FETCH c INTO r;
  RAISE NOTICE '%', r;
END;
$$;

CREATE FUNCTION dyncur_fetch_02() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  c refcursor;
  r record;
BEGIN
  OPEN c FOR EXECUTE 'SELECT $2' USING row(1, 2), row(3, 4);
  FETCH c INTO r;
  RAISE NOTICE '%', r;
END;
$$;

SELECT * FROM plpgsql_check_function('dyncur_fetch_01()');
SELECT * FROM plpgsql_check_function('dyncur_fetch_02()');

DROP FUNCTION dyncur_fetch_01();
DROP FUNCTION dyncur_fetch_02();

-- The plan of the dynamic query of such cursor may be rebuilt when FETCH
-- is checked, e.g. after a change of search_path (made here by an immutable
-- function evaluated by the planner). The plan cache then calls the dynamic
-- SQL parser hooks again, with the state passed to them when the plan was
-- built (it used to be a local variable of check_dynamic_sql()).
CREATE FUNCTION dyncur_fetch_set_search_path() RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  PERFORM set_config('search_path', 'pg_temp, public, pg_catalog', false);
  RETURN 1;
END;
$$;

CREATE FUNCTION dyncur_fetch_03() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  c refcursor;
  r record;
  x int;
BEGIN
  OPEN c FOR EXECUTE 'SELECT $1' USING row(1, 2);
  x := dyncur_fetch_set_search_path();
  FETCH c INTO r;
  RAISE NOTICE '% %', r, x;
END;
$$;

SELECT * FROM plpgsql_check_function('dyncur_fetch_03()');

DROP FUNCTION dyncur_fetch_03();
DROP FUNCTION dyncur_fetch_set_search_path();

-- The check must not release a plan created by the PL/pgSQL executor, even
-- if this plan is invalid, because it can be in use by an outer execution of
-- the checked function. Here the plan of "PERFORM check_self_inner()" is
-- invalidated and the function is checked while this statement is running.
CREATE FUNCTION check_self_inner() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  ALTER FUNCTION check_self_inner() COST 101;
  PERFORM * FROM plpgsql_check_function('check_self()');
END;
$$;

CREATE FUNCTION check_self() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM check_self_inner();
END;
$$;

SELECT check_self();

-- the same with passive mode, the function is checked on recursive call
CREATE FUNCTION passive_self_inner(n int) RETURNS int LANGUAGE plpgsql AS $$
BEGIN
  ALTER FUNCTION passive_self_inner(int) COST 101;
  RETURN passive_self(n - 1);
END;
$$;

CREATE FUNCTION passive_self(n int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE r int;
BEGIN
  IF n <= 0 THEN
    RETURN 0;
  END IF;
  SELECT passive_self_inner(n) INTO r;
  RETURN r;
END;
$$;

SET plpgsql_check.mode = 'every_start';
SELECT passive_self(1);
RESET plpgsql_check.mode;

DROP FUNCTION passive_self(int);
DROP FUNCTION passive_self_inner(int);
DROP FUNCTION check_self();
DROP FUNCTION check_self_inner();
