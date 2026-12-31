# This fixed entry handshake runs before a nested qualification VM admits any
# workload. Its parent command owner pins an actual OS wait on this VM first.
defmodule SubBuild.CommandChild do
  @moduledoc false
  def admit! do
    nonce = System.fetch_env!("SUB_BUILD_COMMAND_OWNER_NONCE")
    true = Regex.match?(~r/\A[0-9a-f]{64}\z/,nonce)
    System.delete_env("SUB_BUILD_COMMAND_OWNER_NONCE")
    pid = String.to_integer(System.pid())
    true = pid > 0
    :ok = IO.binwrite(:stdio,"SUB_BUILD_OWNER " <> nonce <> " " <> Integer.to_string(pid) <> "\n")
    # EOF, a denial or a different original command cannot admit this owner.
    true = IO.binread(:stdio,65) == nonce <> "\n"
    :ok
  end
end
