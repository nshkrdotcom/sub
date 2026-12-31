defmodule RemoteConsumer.ReleaseCheck do
  @moduledoc false

  def run do
    {:ok, _} = Application.ensure_all_started(:sub)
    started = Enum.map(Application.started_applications(), &elem(&1, 0))
    true = Enum.all?([:sub, :ssl, :public_key, :crypto, :telemetry], &(&1 in started))

    # Zero native artifacts shipped in priv/
    case :code.priv_dir(:sub) do
      {:error, :bad_name} ->
        :ok

      dir ->
        dir = to_string(dir)
        false = File.exists?(Path.join(dir, "installed-subd.json"))
        false = File.exists?(Path.join(dir, "installed-subd_ind.json"))
        false = File.dir?(Path.join(dir, "native"))
    end

    # Local native operations fail closed with :artifact_missing
    {:error, %{code: :artifact_missing}} = SubCore.Host.Artifact.installed(:sub, "subd")
    {:error, %{code: :artifact_missing}} = SubCore.Host.Artifact.installed(:sub, "subd_ind")

    # Remote Direct and Remote Independent clients validate cleanly without local binaries
    route = %{
      address: "127.0.0.1",
      port: 1,
      data_address: "127.0.0.1",
      data_port: 2,
      server_name: "h",
      certfile: Path.expand("cert"),
      keyfile: Path.expand("key"),
      cacertfile: Path.expand("ca"),
      profiles: %{"p" => String.duplicate("a", 64)}
    }

    {:ok, rc} = SubRemote.client(route: {:agent, "h"}, routes: %{"h" => route})
    {:ok, ric} = SubIndRemote.client(route: {:agent, "h"}, routes: %{"h" => route})
    {:error, %{code: :invalid_spec}} = SubRemote.run(rc, <<1::128>>, "missing", [], timeout: 5000, max_input_bytes: 0, max_output_bytes: 1)
    true = ric.provider == SubIndRemote

    IO.puts("REMOTE_ONLY_RELEASE_OK")
  end
end
