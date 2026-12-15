drop view if exists 99956_mv_inner;
drop view if exists 99956_mv_left;
drop stream if exists 99956_left;
drop stream if exists 99956_right;

-- Join key sits at a different column position on each side
create stream 99956_left(id uint64, k low_cardinality(string));
create stream 99956_right(k low_cardinality(string), v uint64) primary key k settings mode='versioned_kv';

insert into 99956_right(k, v) values ('k0', 10), ('k1', 11), ('k2', 12), ('k3', 13);
select sleep(2) format Null;

create materialized view 99956_mv_inner as
select l.id as id, l.k as k, r.v as v from 99956_left as l inner join 99956_right as r on l.k = r.k
settings join_algorithm = 'parallel_hash', max_threads = 8;

create materialized view 99956_mv_left as
select l.id as id, l.k as k, r.v as v from 99956_left as l left join 99956_right as r on l.k = r.k
settings join_algorithm = 'parallel_hash', max_threads = 8;

select sleep(2) format Null;
insert into 99956_left(id, k) values (1, 'k0'), (2, 'k1'), (3, 'k2'), (4, 'k3'), (5, 'k0'), (6, 'k1'), (7, 'k2'), (8, 'k3'), (9, 'k9');
select sleep(3) format Null;

select '====== inner join ======';
select id, k, v from table(99956_mv_inner) order by id;
select '====== left join ======';
select id, k, v from table(99956_mv_left) order by id;

drop view if exists 99956_mv_inner;
drop view if exists 99956_mv_left;
drop stream if exists 99956_left;
drop stream if exists 99956_right;
