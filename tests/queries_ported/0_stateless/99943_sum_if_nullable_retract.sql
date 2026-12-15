-- changelog rewrites sum_if/count_if to __sum_retract_if/__count_retract_if; with a nullable argument the
-- null adapter must support negate, return to NULL once every qualifying row is retracted, and survive a
-- checkpoint / recover cycle.

drop view if exists mv_99943_by_key;
drop view if exists mv_99943_global;
drop stream if exists vk_99943;

create stream vk_99943(product_id string, price nullable(float32))
    primary key product_id
    settings mode = 'versioned_kv', flush_threshold_count = 1;

create materialized view mv_99943_by_key as
    select product_id, sum_if(price, price > 100) as s, count_if(price > 100) as c
    from vk_99943 group by product_id
    emit periodic 1s
    settings checkpoint_interval = 1
    storage_settings flush_threshold_ms = 1;

create materialized view mv_99943_global as
    select sum_if(price, price > 100) as s, count_if(price > 100) as c
    from vk_99943
    emit periodic 1s
    settings checkpoint_interval = 1
    storage_settings flush_threshold_ms = 1;

select sleep(3) format Null;

insert into vk_99943(product_id, price) values ('p1', 200), ('p2', null), ('p3', 200), ('p4', 150);

select sleep(3) format Null;

-- p1: qualifying row retracted, replacement fails the filter -> NULL / 0
-- p2: NULL replaced by a qualifying value
-- p3: qualifying row replaced by another qualifying row
-- p4: qualifying row replaced by NULL -> NULL / 0
insert into vk_99943(product_id, price) values ('p1', 50), ('p2', 150), ('p3', 300), ('p4', null);

select sleep(3) format Null;

system pause materialized view mv_99943_by_key;
system pause materialized view mv_99943_global;
system resume materialized view mv_99943_by_key;
system resume materialized view mv_99943_global;

select sleep(2) format Null;

-- after recovery the restored counters must still drive retracts:
-- p2: qualifying row retracted -> NULL / 0; p3: qualifying row replaced -> 500 / 1
insert into vk_99943(product_id, price) values ('p2', 40), ('p3', 500);

select sleep(3) format Null;
select sleep(3) format Null;

select product_id, s, c from table(mv_99943_by_key) order by product_id, _tp_sn desc limit 1 by product_id;
select s, c from table(mv_99943_global) order by _tp_sn desc limit 1;

drop view if exists mv_99943_by_key;
drop view if exists mv_99943_global;
drop stream if exists vk_99943;
