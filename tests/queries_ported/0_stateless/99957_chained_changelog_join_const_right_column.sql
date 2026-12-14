drop view if exists 99957_mv_chained;
drop view if exists 99957_mv_left;
drop view if exists 99957_mv_full;
drop view if exists 99957_mv_left_hybrid;
drop view if exists 99957_mv_full_hybrid;
drop stream if exists 99957_l;
drop stream if exists 99957_r1;
drop stream if exists 99957_r2;

-- OSS has no mutable streams; versioned_kv streams give the same changelog semantics here
create stream 99957_l(k uint64, v string) primary key k settings mode='versioned_kv', flush_threshold_count=1;
create stream 99957_r1(rk string, x uint64) primary key rk settings mode='versioned_kv', flush_threshold_count=1;
create stream 99957_r2(rk string, y uint64) primary key rk settings mode='versioned_kv', flush_threshold_count=1;

-- `tag` and `c` are constant columns and the left row arrives before the right key
create materialized view 99957_mv_chained as
select o.k as k, o.v as v, r1.tag as t1, r2.tag as t2, r1.x as x
from (select 1 as tag, * from 99957_l) as o
left join (select 1 as tag, 7 as c, * from 99957_r1) as r1 on o.tag = r1.tag
left join (select 1 as tag, * from 99957_r2) as r2 on o.tag = r2.tag;

create materialized view 99957_mv_left as
select sum(r1.tag) as s, sum(r1.c) as sc, count() as cnt
from (select 1 as tag, * from 99957_l) as o
left join (select 1 as tag, 7 as c, * from 99957_r1) as r1 on o.tag = r1.tag;

create materialized view 99957_mv_full as
select sum(r1.tag) as s, sum(r1.c) as sc, count() as cnt
from (select 1 as tag, 7 as c, * from 99957_r1) as r1
full join (select 1 as tag, * from 99957_l) as o on r1.tag = o.tag;

create materialized view 99957_mv_left_hybrid as
select sum(r1.tag) as s, sum(r1.c) as sc, count() as cnt
from (select 1 as tag, * from 99957_l) as o
left join (select 1 as tag, 7 as c, * from 99957_r1) as r1 on o.tag = r1.tag
settings default_hash_join = 'hybrid';

create materialized view 99957_mv_full_hybrid as
select sum(r1.tag) as s, sum(r1.c) as sc, count() as cnt
from (select 1 as tag, 7 as c, * from 99957_r1) as r1
full join (select 1 as tag, * from 99957_l) as o on r1.tag = o.tag
settings default_hash_join = 'hybrid';

select sleep(2) format Null;
insert into 99957_l(k, v) values (1, 'a');
select sleep(2) format Null;
insert into 99957_r1(rk, x) values ('r', 100);
select sleep(2) format Null;
insert into 99957_r2(rk, y) values ('r', 200);
select sleep(3) format Null;

select '====== chained ======';
select k, v, t1, t2, x from table(99957_mv_chained) order by t1, t2;
select '====== agg ======';
select 'left', s, sc, cnt from table(99957_mv_left) order by _tp_time desc limit 1;
select 'full', s, sc, cnt from table(99957_mv_full) order by _tp_time desc limit 1;
select 'left_hybrid', s, sc, cnt from table(99957_mv_left_hybrid) order by _tp_time desc limit 1;
select 'full_hybrid', s, sc, cnt from table(99957_mv_full_hybrid) order by _tp_time desc limit 1;

drop view if exists 99957_mv_chained;
drop view if exists 99957_mv_left;
drop view if exists 99957_mv_full;
drop view if exists 99957_mv_left_hybrid;
drop view if exists 99957_mv_full_hybrid;
drop stream if exists 99957_l;
drop stream if exists 99957_r1;
drop stream if exists 99957_r2;
