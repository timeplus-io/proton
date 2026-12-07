CREATE DATABASE IF NOT EXISTS test_99115;

drop stream if exists test_99115.sys_in;
drop stream if exists test_99115.syslog_data;

CREATE STREAM test_99115.syslog_data
(
  `_raw` string,
  `_time` datetime64(3),
  `host` string,
  `facility` uint8,
  `facilityName` string,
  `severity` uint8,
  `severityName` string,
  `appname` string,
  `procid` string,
  `msgid` string,
  `message` string,
  `structuredData` map(string, string),
  `__syslogFail` bool,
  `__srcIpPort` string,
  `_tp_time` datetime64(3) DEFAULT now64(3)
);

select sleep(2) FORMAT Null;

CREATE INPUT test_99115.sys_in
               SETTINGS
                   type='syslog',
                   target_stream='test_99115.syslog_data',
                   udp_port=10514,
                   tcp_port=10514,
                   listen_host='0.0.0.0',
                   default_timezone='UTC';

drop stream test_99115.syslog_data; -- { serverError HAVE_DEPENDENT_OBJECTS }


--  DB::Exception: UDP port 10514 is already in use by another external stream. (NETWORK_ERROR)
CREATE INPUT test_99115.sys_in_duplicate_port
               SETTINGS
                   type='syslog',
                   target_stream='test_99115.syslog_data',
                   udp_port=10514,
                   tcp_port=10514,
                   listen_host='0.0.0.0',
                   default_timezone='UTC'; -- { serverError NETWORK_ERROR }


-- DB::Exception: Method read is not supported by storage Syslog. (NOT_IMPLEMENTED)
select * from test_99115.sys_in; -- { serverError NOT_IMPLEMENTED }

show inputs from test_99115;

show create test_99115.sys_in;

drop stream if exists test_99115.sys_in;
drop stream if exists test_99115.syslog_data;
