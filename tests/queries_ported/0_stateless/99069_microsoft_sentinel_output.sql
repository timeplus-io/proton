DROP STREAM IF EXISTS sentinel_missing_auth;
CREATE EXTERNAL STREAM sentinel_missing_auth (event string) SETTINGS type = 'microsoft-sentinel'; -- { serverError INVALID_SETTING_VALUE }

DROP STREAM IF EXISTS sentinel_ok;
CREATE EXTERNAL STREAM sentinel_ok (event string) SETTINGS type = 'microsoft-sentinel', url = 'http://127.0.0.1:1/ingest', login_url = 'http://127.0.0.1:1/token', oauth_secret = 'secret', client_id = 'client-id';
SELECT 1;
DROP STREAM sentinel_ok;