import pytest

from helpers.cluster import ClickHouseCluster


cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", stay_alive=True)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_restart_with_ipv4_default():
    setting = {"cast_ipv4_ipv6_default_on_conversion_error": 1}
    node.query(
        "CREATE STREAM ipv4_test (id uint64, value string) ENGINE = MergeTree ORDER BY id",
        settings=setting,
    )
    node.query("ALTER STREAM ipv4_test MODIFY COLUMN value ipv4 DEFAULT ''", settings=setting)

    node.query(
        "CREATE STREAM ipv6_test (id uint64, value string) ENGINE = MergeTree ORDER BY id",
        settings=setting,
    )
    node.query("ALTER STREAM ipv6_test MODIFY COLUMN value ipv6 DEFAULT ''", settings=setting)

    node.restart_clickhouse()

    assert node.query(
        "SELECT type FROM system.columns WHERE database = 'default' AND table = 'ipv4_test' AND name = 'value'"
    ) == "ipv4\n"
    assert node.query(
        "SELECT type FROM system.columns WHERE database = 'default' AND table = 'ipv6_test' AND name = 'value'"
    ) == "ipv6\n"
