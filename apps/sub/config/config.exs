import Config

# Compile the private qualification hook only in this project's test build.
config :sub, :transport_reply_loss_test_hook, config_env() == :test
config :sub, :ledger_cut_test_hook, config_env() == :test
config :sub, :run_cleanup_test_hook, config_env() == :test
