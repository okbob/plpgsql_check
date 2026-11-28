set client_min_messages to warning;

create extension if not exists plpgsql_check;

set client_min_messages to notice;

--
-- checks of the format() function
--
-- the format string is parsed when it is a constant, the number of the
-- placeholders is compared against the number of the arguments and the
-- syntax of the format specifiers is validated
--

create table ew_tab1(a int, b text);

-- correct format strings - a simple placeholder, a doubled percent,
-- an explicit argument position, a direct width, the minus flag,
-- the identifier and the literal placeholders
create function ew_f1(p text)
returns void as $$
begin
  raise notice '%', format('%s %s', p, p);
  raise notice '%', format('100%% %s', p);
  raise notice '%', format('%1$s %1$s %2$s', p, p);
  raise notice '%', format('[%10s][%-10s]', p, p);
  raise notice '%', format('%I = %L', p, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f1', fatal_errors => false);

-- an indirect width - the width is taken from the next argument or from
-- the argument on the given position
create function ew_f2(p text, w int)
returns void as $$
begin
  raise notice '%', format('[%*s]', w, p);
  raise notice '%', format('[%2$*1$s]', w, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f2', fatal_errors => false);

-- the arguments are numbered from one
create function ew_f3(p text)
returns void as $$
begin
  raise notice '%', format('%0$s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f3', fatal_errors => false);

-- the same for the position of the width argument
create function ew_f4(p text, w int)
returns void as $$
begin
  raise notice '%', format('%0$*s', w, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f4', fatal_errors => false);

-- the position of the width argument has to be closed by a dollar
create function ew_f5(p text, w int)
returns void as $$
begin
  raise notice '%', format('%*1s', w, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f5', fatal_errors => false);

-- the parsed number has to fit into an integer
create function ew_f6(p text)
returns void as $$
begin
  raise notice '%', format('%99999999999999$s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f6', fatal_errors => false);

-- Adding the format-string argument must not overflow an INT_MAX position.
create function ew_max_position(p text, args text[]) returns void as $$
begin
  execute format('SELECT %2147483647$s', p);
  execute format('SELECT %1$*2147483647$s', p);
  perform format('%2147483647$s', p);
  perform format('%1$*2147483647$s', p);
  execute format('SELECT %2147483647$s', variadic args);
  execute format('SELECT %*2147483647$s %s', variadic args);
end;
$$ language plpgsql;
select sqlstate, message from plpgsql_check_function_tb('ew_max_position',
  fatal_errors => false, security_warnings => true) where level = 'error';
drop function ew_max_position(text, text[]);

-- only s, I and L are known specifiers
create function ew_f7(p text)
returns void as $$
begin
  raise notice '%', format('%d', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f7', fatal_errors => false);

-- the format string cannot end by an unfinished specifier - the parser
-- can stop at any part of the specifier
create function ew_f8(p text, w int)
returns void as $$
begin
  raise notice '%', format('value %', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8', fatal_errors => false);

create function ew_f8a(p text)
returns void as $$
begin
  raise notice '%', format('value %1', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8a', fatal_errors => false);

create function ew_f8b(p text)
returns void as $$
begin
  raise notice '%', format('value %1$', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8b', fatal_errors => false);

create function ew_f8c(p text)
returns void as $$
begin
  raise notice '%', format('value %-', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8c', fatal_errors => false);

create function ew_f8d(p text)
returns void as $$
begin
  raise notice '%', format('value %*', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8d', fatal_errors => false);

create function ew_f8e(p text, w int)
returns void as $$
begin
  raise notice '%', format('value %*1$', w, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8e', fatal_errors => false);

-- the position of the width argument is numbered from one too, and the
-- number of the direct width has to fit into an integer
create function ew_f8f(p text, w int)
returns void as $$
begin
  raise notice '%', format('value %*0$s', w, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8f', fatal_errors => false);

create function ew_f8g(p text, w int)
returns void as $$
begin
  raise notice '%', format('value %*99999999999999$s', w, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8g', fatal_errors => false);

create function ew_f8h(p text)
returns void as $$
begin
  raise notice '%', format('value %99999999999999s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8h', fatal_errors => false);

create function ew_f8i(p text)
returns void as $$
begin
  raise notice '%', format('value %1$99999999999999s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f8i', fatal_errors => false);

-- there have to be enough arguments for all the placeholders
create function ew_f9(p text)
returns void as $$
begin
  raise notice '%', format('%s %s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f9', fatal_errors => false);

-- the same for the indirect width
create function ew_f10(w int)
returns void as $$
begin
  raise notice '%', format('[%*s]', w);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f10', fatal_errors => false);

create function ew_f11(w int)
returns void as $$
begin
  raise notice '%', format('[%2$*3$s]', w, w);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f11', fatal_errors => false);

-- the arguments that are not used by the format string are reported
create function ew_f12(p text)
returns void as $$
begin
  raise notice '%', format('%s', p, p, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f12', fatal_errors => false);

--
-- the format() function as a source of a dynamic query
--
-- when the format string and all the arguments are constants, the result
-- is known and it is checked like a static query
--

create function ew_f13()
returns void as $$
begin
  execute format('select %I from %I', 'a', 'ew_tab1');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f13', fatal_errors => false);

-- an identifier placeholder with an unknown value is replaced by a
-- constant name, so the query cannot be executed, but its syntax is
-- still checked
create function ew_f14(p text)
returns void as $$
begin
  execute format('select a from %I', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f14', fatal_errors => false);

-- a literal placeholder with an unknown value is replaced by NULL
create function ew_f15(p text)
returns void as $$
begin
  execute format('select a from ew_tab1 where b = %L', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f15', fatal_errors => false);

-- a value placeholder with an unknown value makes the result unknown
create function ew_f16(p text)
returns void as $$
begin
  execute format('select a from ew_tab1 where b = %s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f16', fatal_errors => false, security_warnings => true);

-- the same with an explicit argument position and with an indirect width
create function ew_f17(p text, w int)
returns void as $$
begin
  execute format('select %1$I from ew_tab1', 'a');
  execute format('select %*s from ew_tab1', w, 'a');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f17', fatal_errors => false, security_warnings => true);

-- Padding can be required SQL syntax, including after multibyte characters.
create table ew_width_source(U&"\00e9" int, "select" int);
insert into ew_width_source values (1, 1);
create function ew_widths() returns int as $$
declare n int; w text := '1';
begin
  execute format('SELECT%1s1', '') into n;
  execute format('SELECT%-1s1', '') into n;
  execute format('SELECT%*s1', 1, '') into n;
  execute format('SELECT%2$*1$s1', -1, '') into n;
  execute format('SELECT%1$1s%1$1s1', '') into n;
  execute format('SELECT%*s1', w, '') into n;
  execute format('SELECT %-2sFROM ew_width_source', U&'\00e9') into n;
  execute format('SELECT %-9IFROM ew_width_source', 'select') into n;
  execute format('SELECT %5L::int', '1') into n;
  execute format('SELECT%*s 1', null::int, '') into n;
  return n;
end;
$$ language plpgsql;
select ew_widths();
select * from plpgsql_check_function('ew_widths');
drop function ew_widths();
drop table ew_width_source;

-- An unknown width makes the reconstructed query unknown, not malformed.
create function ew_unknown_width(w int) returns int as $$
declare n int;
begin
  execute format('SELECT%*s1', w, '') into n;
  return n;
end;
$$ language plpgsql;
select ew_unknown_width(1);
select level, message from plpgsql_check_function_tb('ew_unknown_width')
 where level = 'error';
drop function ew_unknown_width(int);

create function ew_invalid_width() returns void as $$
begin
  execute format('SELECT%*s1', '-2147483648'::int, '');
end;
$$ language plpgsql;
select sqlstate, message from plpgsql_check_function_tb('ew_invalid_width')
 where level = 'error';
drop function ew_invalid_width();

-- a format string that cannot be evaluated makes the dynamic query
-- unknown - the string ends by an unfinished specifier, it contains an
-- unknown specifier, it needs more arguments than it gets, or it refers
-- to an argument or to a width argument behind the last one
create function ew_f18(p text)
returns void as $$
begin
  execute format('select %s %s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18', fatal_errors => false, security_warnings => true);

create function ew_f18a()
returns void as $$
begin
  execute format('select 1 %');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18a', fatal_errors => false);

create function ew_f18b()
returns void as $$
begin
  execute format('select 1 -- 100%%');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18b', fatal_errors => false);

create function ew_f18c()
returns void as $$
begin
  execute format('select %d', 1);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18c', fatal_errors => false);

create function ew_f18d()
returns void as $$
begin
  execute format('select %2$*5$s', 'a', 'b');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18d', fatal_errors => false);

create function ew_f18e()
returns void as $$
begin
  execute format('select %*s');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18e', fatal_errors => false);

create function ew_f18f()
returns void as $$
begin
  execute format('select %3$s', 'a');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18f', fatal_errors => false);

create function ew_f18g()
returns void as $$
begin
  execute format('select %s %s', 'a');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18g', fatal_errors => false);

-- an argument of the format string which is not a string is not a source
-- of a SQL injection
create function ew_f18h(n int)
returns void as $$
begin
  execute format('select %s', n);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18h', fatal_errors => false, security_warnings => true);

--
-- detection of the SQL injection in the dynamic queries
--

-- the format string itself is a variable, so nothing can be checked
create function ew_f19(p text, q text)
returns void as $$
begin
  execute format(p, q);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f19', security_warnings => true);

-- the arguments of a function are not sanitized
create function ew_f20(p text)
returns void as $$
begin
  execute upper(p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f20', security_warnings => true);

-- a named argument is checked like a positional one
create function ew_id(val text)
returns text as $$ begin return val; end $$ language plpgsql;

create function ew_f21(p text)
returns void as $$
begin
  execute ew_id(val => p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f21', security_warnings => true);

-- a function whose arguments are not strings is safe
create function ew_f22(n int)
returns void as $$
begin
  execute ew_id(n::text);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f22', security_warnings => true);

-- an expression that the walker does not know is considered safe
create function ew_f23(p text)
returns void as $$
begin
  execute case when p is null then 'select 1' else 'select 2' end;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f23', security_warnings => true);

-- a sanitized value is safe
create function ew_f24(p text)
returns void as $$
begin
  execute 'select * from ' || quote_ident(p);
  execute 'select ' || quote_literal(p);
  execute 'select ' || quote_nullable(p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f24', security_warnings => true);

--
-- detection of an implicit cast of a table attribute
--

-- the type of the variable is wider than the type of the attribute, so
-- the attribute is casted and the index on it cannot be used
create function ew_f25(p bigint)
returns int as $$
declare r int;
begin
  select a into r from ew_tab1 where a = p;
  return r;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f25', performance_warnings => true);

-- an explicit cast written by the user is not reported
create function ew_f26(p bigint)
returns int as $$
declare r int;
begin
  select a into r from ew_tab1 where a::bigint = p;
  return r;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f26', performance_warnings => true);

-- the casted expression is not a plain attribute
create function ew_f27(p bigint)
returns int as $$
declare r int;
begin
  select a into r from ew_tab1 where abs(a) = p;
  return r;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f27', performance_warnings => true);

--
-- volatility of XML expressions
--

-- XMLELEMENT calls the output function of the argument, so the result
-- depends on TimeZone and the routine cannot be IMMUTABLE
create function ew_f28(p timestamptz)
returns xml as $$
begin
  return xmlelement(name a, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f28', performance_warnings => true);

-- XMLCONCAT is immutable
create function ew_f28a(p xml)
returns xml as $$
begin
  return xmlconcat(p, p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f28a', performance_warnings => true);

--
-- collecting of the dependencies
--

-- an operator that is not in pg_catalog is a dependency of the routine,
-- a prefix operator has no type on its left side
create function ew_neg(int)
returns int as $$ select -$1 $$ language sql immutable;

create operator @# (function = ew_neg, rightarg = int);

create function ew_f29(n int)
returns int as $$
begin
  return @# n;
end;
$$ language plpgsql;

select type, schema, name, params from plpgsql_show_dependency_tb('ew_f29');

-- an operator is listed once, even when it is used repeatedly
create function ew_f29c(n int)
returns int as $$
begin
  return @# (@# n);
end;
$$ language plpgsql;

select type, schema, name, params from plpgsql_show_dependency_tb('ew_f29c');

-- aggregates and window functions are functions, and the operators used by
-- ANY, IS DISTINCT FROM and NULLIF are operators like the others
create function ew_eq(int, int)
returns bool as $$ select $1 = $2 $$ language sql immutable;
create function ew_eq(int, text)
returns bool as $$ select $1::text = $2 $$ language sql immutable;
create function ew_eq(text, int)
returns bool as $$ select $1 = $2::text $$ language sql immutable;
create operator ### (function = ew_eq, leftarg = int, rightarg = int);
create operator = (function = ew_eq, leftarg = int, rightarg = text);
create operator = (function = ew_eq, leftarg = text, rightarg = int);
create aggregate ew_sum(int) (sfunc = int4pl, stype = int);
create aggregate ew_max(int) (sfunc = int4larger, stype = int);

create function ew_f29d(n int, t text)
returns int as $$
begin
  if n ### any(array[1, 2]) or n is distinct from t or nullif(t, n) is null then
    return (select ew_sum(i) from generate_series(1, n) g(i));
  end if;
  return (select ew_max(i) over () from generate_series(1, n) g(i) limit 1);
end;
$$ language plpgsql;

select type, schema, name, params
  from plpgsql_show_dependency_tb('ew_f29d')
 order by type, params, name;

drop function ew_f29d(int, text);
drop aggregate ew_max(int);
drop aggregate ew_sum(int);
drop operator = (text, int);
drop operator = (int, text);
drop operator ### (int, int);
drop function ew_eq(text, int);
drop function ew_eq(int, text);
drop function ew_eq(int, int);

-- the operators of a row comparison are operators of a btree operator family
create function ew_lt(int, int)
returns bool as $$ select $1 < $2 $$ language sql immutable;
create function ew_cmp(int, int)
returns int as $$ select btint4cmp($1, $2) $$ language sql immutable;
create operator <<< (function = ew_lt, leftarg = int, rightarg = int);
create operator family ew_fam using btree;
alter operator family ew_fam using btree
  add operator 1 <<< (int, int), function 1 ew_cmp(int, int);

create function ew_f29e(a int, b int)
returns bool as $$
begin
  return (a, b) <<< (1, 2);
end;
$$ language plpgsql;

select type, schema, name, params from plpgsql_show_dependency_tb('ew_f29e');

drop function ew_f29e(int, int);
drop operator family ew_fam using btree;
drop operator <<< (int, int);
drop function ew_cmp(int, int);
drop function ew_lt(int, int);

-- a view used by a query is a dependency of the routine, like the relations
-- used by the view
create view ew_view1 as select a from ew_tab1;

create function ew_f29a()
returns int as $$
begin
  return (select a from ew_view1 limit 1);
end;
$$ language plpgsql;

select type, schema, name, params from plpgsql_show_dependency_tb('ew_f29a');

-- a routine that reads a view cannot be IMMUTABLE, even when the view
-- doesn't use any relation
create view ew_view2 as select 1 as a;

create function ew_f29b()
returns int as $$
begin
  return (select a from ew_view2);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f29b', performance_warnings => true);

-- Explicit VARIADIC arrays supply their elements, not one array argument.
create function ew_f30(p text)
returns void as $$
begin
  raise notice '%', format('%s %s', variadic array['a', p]);
  raise notice '%', format('%s %s', variadic '{a,b}'::text[]);
  raise notice '%', format('%s %s', variadic '[0:1]={a,b}'::text[]);
  raise notice '%', format('%s %s', variadic array[1, 2]);
  raise notice '%', format('%s %s %s %s', variadic array[['a', p], ['b', p]]);
  raise notice '%', format('plain', variadic array[]::text[]);
  raise notice '%', format('plain', variadic null::text[]);
  raise notice '%', format('%s%L', variadic array[null, null]::text[]);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f30', fatal_errors => false);

-- Unknown array lengths do not disable format syntax validation.
create function ew_f31(args text[])
returns text as $$
begin
  return format('%s %s', variadic args);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f31');

create function ew_f32()
returns text as $$
begin
  return format('%s %s', variadic array['a']);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f32');

create function ew_f33(args text[])
returns text as $$
begin
  return format('%s %Q', variadic args);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f33');

create function ew_f34()
returns text as $$
begin
  return format('%s', variadic null::text[]);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f34');

-- Constant synthesis uses the same expanded arguments, including NULLs.
create function ew_f35()
returns int as $$
declare r record;
begin
  execute format('select %s%L::int as n', variadic array[null, '7']) into r;
  return r.n;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f35');
select ew_f35();

create function ew_f36()
returns int as $$
declare r record;
begin
  execute format('select %L::int as n', variadic array[null]::text[]) into r;
  return r.n;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f36');
select ew_f36() is null;

-- An explicit position resets subsequent implicit argument consumption.
create function ew_f37(a text, b text)
returns text as $$
begin
  return format('%s %s %1$s %s', a, b);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f37');
select ew_f37('a', 'b');

create function ew_f38()
returns text as $$
begin
  return format('%s %s %*1$s', 3, 'a');
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f38');
select ew_f38();

create function ew_f39(a text, b text)
returns text as $$
begin
  return format('%2$s %s', a, b);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f39');

-- Synthesis must follow the same cursor for ordinary and VARIADIC calls.
create function ew_f40()
returns int as $$
declare a int; b int;
begin
  execute format('select %s + %s + %1$s + %s', '1', '2') into a;
  execute format('select %s + %s + %1$s + %s', variadic array['1', '2']) into b;
  return a + b;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f40');
select ew_f40();

create function ew_f41()
returns int as $$
declare a int;
begin
  execute format('select %s + %s + %*1$s', 1, 2) into a;
  return a;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f41');
select ew_f41();

drop function ew_f37(text, text);
drop function ew_f38();
drop function ew_f39(text, text);
drop function ew_f40();
drop function ew_f41();
drop function ew_f30(text);
drop function ew_f31(text[]);
drop function ew_f32();
drop function ew_f33(text[]);
drop function ew_f34();
drop function ew_f35();
drop function ew_f36();

drop function ew_f1(text);
drop function ew_f2(text, int);
drop function ew_f3(text);
drop function ew_f4(text, int);
drop function ew_f5(text, int);
drop function ew_f6(text);
drop function ew_f7(text);
drop function ew_f8(text, int);
drop function ew_f8a(text);
drop function ew_f8b(text);
drop function ew_f8c(text);
drop function ew_f8d(text);
drop function ew_f8e(text, int);
drop function ew_f8f(text, int);
drop function ew_f8g(text, int);
drop function ew_f8h(text);
drop function ew_f8i(text);
drop function ew_f9(text);
drop function ew_f10(int);
drop function ew_f11(int);
drop function ew_f12(text);
drop function ew_f13();
drop function ew_f14(text);
drop function ew_f15(text);
drop function ew_f16(text);
drop function ew_f17(text, int);
drop function ew_f18(text);
drop function ew_f18a();
drop function ew_f18b();
drop function ew_f18c();
drop function ew_f18d();
drop function ew_f18e();
drop function ew_f18f();
drop function ew_f18g();
drop function ew_f18h(int);
drop function ew_f19(text, text);
drop function ew_f20(text);
drop function ew_f21(text);
drop function ew_f22(int);
drop function ew_f23(text);
drop function ew_f24(text);
drop function ew_f25(bigint);
drop function ew_f26(bigint);
drop function ew_f27(bigint);
drop function ew_f28(timestamptz);
drop function ew_f28a(xml);
drop function ew_f29(int);
drop function ew_f29a();
drop function ew_f29b();
drop function ew_f29c(int);
drop view ew_view1;
drop view ew_view2;
drop function ew_id(text);
drop operator @# (none, int);
drop function ew_neg(int);
drop table ew_tab1;

-- a variable assigned by INTO, by FETCH, by GET DIAGNOSTICS or by FOREACH
-- is not known to be sanitized
create table ew_sanit_tab(a text);

create function ew_sanit(p text, arr text[])
returns void as $$
declare
  x text;
  c cursor for select a from ew_sanit_tab;
begin
  x := quote_ident(p);
  select a into x from ew_sanit_tab;
  execute 'select * from ' || x;

  x := quote_ident(p);
  execute 'select a from ew_sanit_tab where a = $1' into x using p;
  execute 'select * from ' || x;

  x := quote_ident(p);
  open c;
  fetch c into x;
  close c;
  execute 'select * from ' || x;

  x := quote_ident(p);
  begin
    perform p::int;
  exception when others then
    get stacked diagnostics x = message_text;
  end;
  execute 'select * from ' || x;

  foreach x in array arr
  loop
    execute 'select * from ' || x;
  end loop;

  -- sanitized
  x := quote_ident(p);
  execute 'select * from ' || x;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_sanit', security_warnings => true);

drop function ew_sanit(text, text[]);
drop table ew_sanit_tab;

-- the check of SQL injection parses the format string again, but the error
-- of the format string is reported only once
create function ew_f18i(p text)
returns void as $$
begin
  execute format('select %I %s', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18i', fatal_errors => false, security_warnings => true);

-- the same for errors found by the parser of the format specifier, and
-- for the check of the assignment of a variable
create function ew_f18j(p text)
returns void as $$
declare v text;
begin
  execute format('select %I %', p);
  v := format('select %L %0$s', p);
  execute v;
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f18j', fatal_errors => false, security_warnings => true);

drop function ew_f18i(text);
drop function ew_f18j(text);

-- the result of COALESCE, CASE, NULLIF, GREATEST and LEAST can be
-- the value of an unsanitized argument, so it is not safe, and a variable
-- assigned from such an expression is not sanitized
create function ew_f23a(p text)
returns void as $$
declare v text;
begin
  execute 'select ' || coalesce(p, '1');
  execute 'select ' || case when p is null then '1' else p end;
  execute 'select ' || nullif(p, '');
  execute 'select ' || greatest(p, '1');
  execute 'select ' || least(p, '1');
  v := coalesce(p, '');
  execute 'select * from ' || v;
  -- sanitized or constant results are safe
  execute 'select ' || coalesce(quote_literal(p), '1');
  execute 'select ' || case when p is null then '1' else quote_literal(p) end;
  execute 'select ' || nullif('1', p);
end;
$$ language plpgsql;

select * from plpgsql_check_function('ew_f23a', security_warnings => true);

drop function ew_f23a(text);
