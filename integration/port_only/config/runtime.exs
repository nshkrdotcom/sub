import Config

# Optional isolated namespace for the independent release's restart smoke.
# The first controller uses an explicit directory; only the second enables
# automatic discovery through ordinary application configuration.
if dir = System.get_env("SUB_CONSUMER_RECOVERY_DIR") do
  config :sub, state_dir: dir
end
