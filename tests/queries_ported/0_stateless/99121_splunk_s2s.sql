DROP DATABASE IF EXISTS db99121 CASCADE;

CREATE DATABASE db99121;

CREATE STREAM db99121.invalid_target
(
    invalid_col string
);

CREATE STREAM db99121.target
(
  `_raw` string,
  `fields` map(string, string),
  `host` string,
  `_index` string,
  `source` string,
  `sourcetype` string
);

-- target_stream is required
CREATE EXTERNAL STREAM db99121.s2s SETTINGS type='splunk-s2s', tcp_port=7078; -- { serverError INVALID_CONFIG_PARAMETER }
-- target stream must have the required string columns and an optional map(string, string) fields column
CREATE EXTERNAL STREAM db99121.s2s SETTINGS type='splunk-s2s', tcp_port=7078, target_stream='db99121.invalid_target'; -- { serverError NO_SUCH_COLUMN_IN_STREAM }
-- only the v4 protocol is supported
CREATE EXTERNAL STREAM db99121.s2s SETTINGS type='splunk-s2s', tcp_port=7078, target_stream='db99121.target', version='v3'; -- { serverError UNSUPPORTED }
-- valid settings start the S2S listener
CREATE EXTERNAL STREAM db99121.s2s SETTINGS type='splunk-s2s', tcp_port=7078, target_stream='db99121.target';

DROP DATABASE db99121 CASCADE;