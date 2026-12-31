select * from (select untuple((1,2)));
select * from (select 10 as x, untuple((1,2)));
select * from (select untuple((1,2))) settings allow_experimental_analyzer=1;
