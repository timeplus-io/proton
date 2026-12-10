CREATE DATABASE IF NOT EXISTS test_99116;

drop stream if exists test_99116.netflow_in;
drop stream if exists test_99116.netflow_data;

CREATE STREAM test_99116.netflow_data
(
  `_time` datetime64(3),
  `start_time` datetime64(3),
  `end_time` datetime64(3),
  `duration_ms` uint64,
  `src_ip` string,
  `dst_ip` string,
  `src_port` uint16,
  `dst_port` uint16,
  `protocol` uint8,
  `ip_version` uint8,
  `bytes` uint64,
  `packets` uint64,
  `tcp_flags` uint8,
  `src_vlan` uint16,
  `dst_vlan` uint16,
  `tos` uint8,
  `src_as` uint32,
  `dst_as` uint32,
  `next_hop` string,
  `input_if_index` uint32,
  `output_if_index` uint32,
  `fields` map(string, string),
  `version` uint16,
  `__netflowFail` bool,
  `__srcIpPort` string,
  `__netflowRaw` string,
  `_tp_time` datetime64(3) DEFAULT now64(3)
);

select sleep(2) FORMAT Null;

CREATE EXTERNAL STREAM test_99116.netflow_in
               SETTINGS
                   type='netflow',
                   target_stream='test_99116.netflow_data',
                   udp_port=10515,
                   listen_host='0.0.0.0';

drop stream test_99116.netflow_data; -- { serverError HAVE_DEPENDENT_OBJECTS }


--  DB::Exception: UDP port 10515 is already in use by another external stream. (NETWORK_ERROR)
CREATE EXTERNAL STREAM test_99116.netflow_in_duplicate_port
               SETTINGS
                   type='netflow',
                   target_stream='test_99116.netflow_data',
                   udp_port=10515,
                   listen_host='0.0.0.0'; -- { serverError NETWORK_ERROR }


-- DB::Exception: Method read is not supported by storage Netflow. (NOT_IMPLEMENTED)
select * from test_99116.netflow_in; -- { serverError NOT_IMPLEMENTED }

show create test_99116.netflow_in;

drop stream if exists test_99116.netflow_in;
drop stream if exists test_99116.netflow_data;
