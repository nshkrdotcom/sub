import Config

if config_env() == :test do
  config :sub,
    run_cleanup_test_hook: true,
    foundation_probes: true,
    ledger_cut_test_hook: true,
    transport_reply_loss_test_hook: true

  config :sub_agent,
    agent_deadline_test_hook: true

  config :sub_host,
    native_command_test_hook: true

  config :sub_ind_core,
    transport_reply_loss_test_hook: true,
    ledger_cut_test_hook: true
end
