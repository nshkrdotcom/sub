import Config

# Compile the private qualification hook only in this project's test build.
config :sub_ind, :transport_reply_loss_test_hook, config_env() == :test
