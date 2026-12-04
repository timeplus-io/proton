DROP DATABASE IF EXISTS db99120 CASCADE;

CREATE DATABASE db99120;

CREATE STREAM db99120.target_stream1
(
    invalid_col string
);

CREATE STREAM db99120.target_stream2
(
  `_raw` string,
  `fields` map(string, string),
  `host` string,
  `_index` string,
  `source` string,
  `sourcetype` string
);

CREATE EXTERNAL STREAM db99120.hec1 SETTINGS type='splunk-hec', tcp_port=7077; -- { serverError INVALID_CONFIG_PARAMETER }
CREATE EXTERNAL STREAM db99120.hec1 SETTINGS type='splunk-hec', tcp_port=7077, target_stream='db99120.target_stream1'; -- { serverError NO_SUCH_COLUMN_IN_STREAM }
CREATE EXTERNAL STREAM db99120.hec1 SETTINGS type='splunk-hec', tcp_port=7077, target_stream='db99120.target_stream2';

DROP DATABASE db99120 CASCADE;
