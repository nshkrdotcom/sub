defmodule RemoteConsumer do
  @moduledoc false

  def verify do
    {:ok, _} = Application.ensure_all_started(:sub_ind_remote)
    started = Application.started_applications() |> Enum.map(&elem(&1, 0))

    true =
      Enum.all?(
        [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote, :ssl, :public_key],
        &(&1 in started)
      )

    false = Enum.any?([:sub, :sub_ind], &(&1 in started))
    false = Code.ensure_loaded?(Sub)
    false = Code.ensure_loaded?(SubInd.Local)
    false = Code.ensure_loaded?(Mix)

    false = Code.ensure_loaded?(SubCore.Host.Artifact)

    for app <- [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote] do
      case :code.priv_dir(app) do
        {:error, :bad_name} -> :ok
        dir -> false = File.exists?(Path.join(to_string(dir), "installed-native.json"))
      end
    end

    for module <- Application.spec(:sub_ind_core, :modules) do
      {:ok, {^module, [imports: imports]}} = :beam_lib.chunks(:code.which(module), [:imports])

      false =
        Enum.any?(imports, fn {target, _, _} ->
          name = Atom.to_string(target)

          String.starts_with?(name, "Elixir.SubCore.Host") or
            String.starts_with?(name, "Elixir.SubInd.Local")
        end)
    end

    {:error, %{code: :invalid_spec, stage: :route, retry: :never}} = SubIndRemote.client([])

    unbound = %SubInd.Client{host: "local", route: :local, provider: nil}

    {:error, %{code: :unsupported_capability, stage: :route, retry: :never}} =
      SubInd.capabilities(unbound, <<0::128>>)

    :ok
  end

  @doc "Use an explicitly provisioned authenticated host; this never starts a local helper."
  def remote! do
    :ok = verify()
    host = System.fetch_env!("SUB_AGENT_HOST")
    profile = System.fetch_env!("SUB_AGENT_PROFILE")

    route = %{
      address: System.fetch_env!("SUB_AGENT_ADDRESS"),
      port: System.fetch_env!("SUB_AGENT_PORT") |> String.to_integer(),
      certfile: System.fetch_env!("SUB_AGENT_CERTFILE"),
      keyfile: System.fetch_env!("SUB_AGENT_KEYFILE"),
      cacertfile: System.fetch_env!("SUB_AGENT_CACERTFILE"),
      profiles: %{profile => System.fetch_env!("SUB_AGENT_PROFILE_DIGEST")}
    }

    namespace = System.fetch_env!("SUB_AGENT_NAMESPACE") |> Base.decode16!(case: :lower)
    true = byte_size(namespace) == 16
    args = System.get_env("SUB_AGENT_ARGS_JSON", "[]") |> JSON.decode!()
    true = is_list(args) and Enum.all?(args, &is_binary/1)
    {:ok, client} = SubIndRemote.client(route: {:agent, host}, routes: %{host => route})
    {:ok, _} = SubInd.capabilities(client, namespace)

    stdin =
      case System.get_env("SUB_AGENT_STDIN", "pipe") do
        "pipe" -> :pipe
        "closed" -> :closed
        _ -> raise "SUB_AGENT_STDIN must be pipe or closed"
      end

    containment =
      case System.fetch_env!("SUB_AGENT_CONTAINMENT") do
        "root" -> :root
        "group" -> :group
        "strong" -> :strong
        _ -> raise "SUB_AGENT_CONTAINMENT must be root, group or strong"
      end

    opts = [
      session_id: :crypto.strong_rand_bytes(16),
      operation_id: :crypto.strong_rand_bytes(16),
      stdin: stdin,
      stdout: :discard,
      stderr: :discard,
      deadline_ms: 30_000,
      drain_timeout_ms: 2000,
      containment: containment,
      output: %{bytes: 0, overflow: :block, retention_ms: 30_000}
    ]

    {:ok, anchor, raw} = SubInd.plan(client, namespace, {:profile, profile}, args, opts)
    launch!(client, anchor, raw, stdin)
  end

  defp launch!(client, anchor, raw, stdin) do
    path = System.fetch_env!("SUB_AGENT_ANCHOR_FILE")
    false = File.exists?(path)
    attach_id = :crypto.strong_rand_bytes(16)

    record = %{
      anchor: SubInd.Contract.RecoveryAnchor.portable(anchor),
      lease_ms: anchor.lease_ms,
      raw_start_b64: Base.encode64(raw),
      attach_id: Base.encode16(attach_id, case: :lower)
    }

    File.write!(path, JSON.encode!(record), [:exclusive, :sync])

    {:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
    {:ok, handle} = SubInd.connect(client, anchor, attach_id: attach_id)
    {:ok, _} = SubInd.start(handle, raw)
    if stdin == :pipe, do: {:ok, _} = SubInd.close_stdin(handle)
    {:ok, final} = SubInd.wait(handle, timeout: 30_000)
    true = final.root_exit in [{:code, 0}, {:windows_code, 0}]
    {:confirmed, _} = final.cleanup
    true = final.output_complete?
    :ok = SubInd.forget(handle)
    IO.puts("SUB_REMOTE_CONSUMER_PASS")
    :ok
  end
end
