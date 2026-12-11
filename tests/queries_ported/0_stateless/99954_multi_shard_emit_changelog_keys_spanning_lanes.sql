-- Every key updated on any lane must be emitted by EMIT CHANGELOG / EMIT ON UPDATE, not only keys
-- updated on the lane that ran the previous finalization.

drop view if exists 99954_changelog_lanes_mv;
drop view if exists 99954_on_update_lanes_mv;
drop stream if exists 99954_changelog_lanes_out;
drop stream if exists 99954_on_update_lanes_out;
drop stream if exists 99954_changelog_lanes;

create stream 99954_changelog_lanes(lane uint8, k uint32) settings shards=2, sharding_expr='to_int(lane)';
create stream 99954_changelog_lanes_out(k uint32, c uint64, _tp_delta int8) settings flush_threshold_count=1;
create stream 99954_on_update_lanes_out(k uint32, c uint64) settings flush_threshold_count=1;

create materialized view 99954_changelog_lanes_mv into 99954_changelog_lanes_out as
    select k, count() as c, _tp_delta
    from 99954_changelog_lanes
    group by k
    emit changelog periodic 500ms;

create materialized view 99954_on_update_lanes_mv into 99954_on_update_lanes_out as
    select k, count() as c
    from 99954_changelog_lanes
    group by k
    emit periodic 500ms on update;

select sleep(2) format Null;

insert into 99954_changelog_lanes(lane, k) values (0, 1) (1, 2);
select sleep(2) format Null;

insert into 99954_changelog_lanes(lane, k) values (0, 1) (1, 2);
select sleep(2) format Null;

insert into 99954_changelog_lanes(lane, k) values (0, 1) (1, 2);
select sleep(3) format Null;
select sleep(1) format Null;

select 'emit changelog';
select k, c, _tp_delta from table(99954_changelog_lanes_out) order by k, c, _tp_delta;
select k, sum(_tp_delta) from table(99954_changelog_lanes_out) group by k order by k;

select 'emit on update';
select k, c from table(99954_on_update_lanes_out) order by k, c;

drop view if exists 99954_changelog_lanes_mv;
drop view if exists 99954_on_update_lanes_mv;
drop stream if exists 99954_changelog_lanes_out;
drop stream if exists 99954_on_update_lanes_out;
drop stream if exists 99954_changelog_lanes;
