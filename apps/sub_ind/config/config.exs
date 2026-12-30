import Config

# The provider uses the controller's runtime. Qualification hooks belong to
# that one runtime and are compiled only for the owning test environment.
config :sub_ind_core, :transport_reply_loss_test_hook, config_env() == :test
config :sub_ind_core, :ledger_cut_test_hook, config_env() == :test
config :sub_ind_core, :agent_deadline_test_hook, config_env() == :test
