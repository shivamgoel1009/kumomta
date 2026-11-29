local kumo = require 'kumo'

local TEST_DIR = os.getenv 'KUMOD_TEST_DIR'
local SINK_PORT = tonumber(os.getenv 'KUMOD_SMTP_SINK_PORT')
local PARALLEL = tonumber(os.getenv 'KUMOD_HTTPINJECT_PARALLEL')
local BATCH = tonumber(os.getenv 'KUMOD_HTTPINJECT_BATCH')

kumo.on('pre_init', function()
  -- Ensure that there are idle threads available for additional workers,
  -- regardless of the number of CPUs on the machine running the test.
  kumo.set_httpinject_threads(4)
  if PARALLEL or BATCH then
    kumo.configure_httpinject_pipeline {
      max_parallel_per_request = PARALLEL or 1,
      batch_save_max_messages = BATCH or 1,
    }
  end
end)

kumo.on('init', function()
  kumo.start_http_listener {
    listen = '127.0.0.1:0',
  }

  kumo.define_spool {
    kind = 'RocksDB',
    name = 'data',
    path = TEST_DIR .. '/data-spool',
  }

  kumo.define_spool {
    kind = 'RocksDB',
    name = 'meta',
    path = TEST_DIR .. '/meta-spool',
  }
end)

kumo.on('http_message_generated', function(msg)
  -- Keep each recipient in flight long enough for the workers of a
  -- request to overlap.
  kumo.time.sleep(0.2)
  local recipient = tostring(msg:recipient())
  if recipient:find '^fail' then
    error('rejected ' .. recipient)
  end
end)

kumo.on(
  'get_queue_config',
  function(_domain, _tenant, _campaign, _routing_domain)
    return kumo.make_queue_config {
      protocol = {
        smtp = {
          mx_list = { 'localhost:' .. SINK_PORT },
        },
      },
    }
  end
)

kumo.on('get_egress_path_config', function(_domain, _source_name, _site_name)
  return kumo.make_egress_path {
    enable_tls = 'OpportunisticInsecure',
    prohibited_hosts = {},
  }
end)
