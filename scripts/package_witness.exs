# A standalone installed-package consumer. Run with `mix run --no-start` from
# the coordinator's extracted dependency graph; no sibling source is loaded.
defmodule Sub.PackageWitness do
  @family [:sub, :sub_core, :sub_host, :sub_agent, :sub_ind_core]
  @timeout 15_000

  def main(args) do
    {opts, [], []} =
      OptionParser.parse(args, strict: [mode: [:string, :keep], inputs: [:string, :keep]])

    true = Enum.sort(Keyword.keys(opts)) == [:inputs, :mode]
    mode = Keyword.fetch!(opts, :mode)
    true = mode in ["local", "remote-only"]
    input_path = Keyword.fetch!(opts, :inputs)
    true = Path.type(input_path) == :absolute
    root = input_path |> File.read!() |> JSON.decode!()
    "snakebridge.artifact-inputs/1" = Map.fetch!(root, "schema")
    input = Map.fetch!(root, "sub")
    false = System.get_env("SUB_DEPENDENCIES") == "checkout"
    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:sub)

    versions =
      Map.new(@family, fn app ->
        version = app |> Application.spec(:vsn) |> to_string()
        true = version == "0.2.0"
        {Atom.to_string(app), version}
      end)

    result =
      case mode do
        "local" -> local(input)
        "remote-only" -> remote(input)
      end

    IO.puts(
      JSON.encode!(%{
        schema: "sub.package-witness/1",
        mode: mode,
        versions: versions,
        result: result,
        qualification: "actual-installed-consumer"
      })
    )
  end

  defp local(input) do
    for product <- ["subd", "subd_ind"] do
      {:ok, artifact} = SubCore.Host.Artifact.installed(:sub, product)
      true = File.regular?(artifact.path)
      true = artifact.sha256 == input["artifacts"][product]
    end

    direct = input["direct"]

    {:ok, value} =
      Sub.run(direct["executable"], direct["args"],
        timeout: @timeout,
        max_input_bytes: 0,
        max_output_bytes: 65_536
      )

    assert_result(value, direct)

    independent = input["independent"]
    ns = fixed_id(independent["namespace_id"])
    settings = independent["namespace"]
    true = Path.type(settings["path"]) == :absolute
    true = Path.type(settings["audit_dir"]) == :absolute

    Application.put_env(:sub, :independent_namespaces, [
      %{
        id: ns,
        path: settings["path"],
        audit_dir: settings["audit_dir"],
        priv: :code.priv_dir(:sub) |> to_string(),
        package_version: "0.2.0",
        sha256: input["artifacts"]["subd_ind"],
        mode: :current
      }
    ])

    {:ok, client} = SubInd.Local.client()
    identity = independent(client, ns, independent["executable"], independent)
    %{direct: "executed", independent: identity}
  end

  defp remote(input) do
    for executable <- ["cargo", "rustc", "rustup"], do: nil = System.find_executable(executable)
    # A warm build must not make a none-mode consumer appear native-capable.
    for product <- ["subd", "subd_ind"] do
      {:error, %{code: :artifact_missing}} = SubCore.Host.Artifact.installed(:sub, product)
    end

    case :code.priv_dir(:sub) do
      {:error, :bad_name} ->
        :ok

      priv ->
        false = File.exists?(Path.join(to_string(priv), "native"))
        false = File.exists?(Path.join(to_string(priv), "native-manifest.json"))
    end

    host = input["host_id"]
    route = route(input["route"])
    options = [route: {:agent, host}, routes: %{host => route}]
    {:ok, direct_client} = SubRemote.client(options)
    direct = input["direct"]

    {:ok, value} =
      SubRemote.run(
        direct_client,
        fixed_id(direct["namespace_id"]),
        direct["profile_id"],
        direct["args"],
        timeout: @timeout,
        max_input_bytes: 0,
        max_output_bytes: 65_536
      )

    assert_result(value, direct)
    {:ok, independent_client} = SubIndRemote.client(options)
    independent = input["independent"]

    identity =
      independent(
        independent_client,
        fixed_id(independent["namespace_id"]),
        {:profile, independent["profile_id"]},
        independent
      )

    %{direct: "executed-over-mtls", independent: identity, local_artifacts: "absent"}
  end

  defp independent(client, ns, executable, input) do
    # Both endpoints must actually produce the selected bytes. A correct
    # unsupported or restricted-placement refusal is an error in this cell.
    {:ok, anchor, raw} =
      SubInd.plan(client, ns, executable, input["args"],
        session_id: :crypto.strong_rand_bytes(16),
        operation_id: :crypto.strong_rand_bytes(16),
        deadline_ms: @timeout,
        drain_timeout_ms: 2_000,
        stdin: :closed,
        stdout: :capture,
        stderr: :capture,
        containment: scope(input["containment"]),
        output: %{bytes: 65_536, overflow: :block, retention_ms: 30_000}
      )

    {:ok, ^anchor} = SubInd.prepare(client, anchor, raw)

    {:ok, handle} =
      SubInd.connect(client, anchor, attach_id: :crypto.strong_rand_bytes(16), timeout: @timeout)

    {:ok, status} = SubInd.start(handle, raw, timeout: @timeout)
    {:ok, identity} = SubCore.Observation.identity(handle, status)
    {:ok, result} = SubInd.wait(handle, timeout: @timeout)
    stdout = output(handle, :stdout, 0, [], 0)
    stderr = output(handle, :stderr, 0, [], 0)
    assert_result(%{result: result, stdout: stdout, stderr: stderr}, input)
    :ok = SubInd.forget(handle)
    identity
  end

  defp output(handle, channel, cursor, chunks, size) when size <= 65_536 do
    {:ok, result} = SubInd.read(handle, channel, cursor, max_bytes: 65_536, timeout: @timeout)
    nil = result.gap
    nil = result.truncation
    true = result.next_cursor >= cursor
    next_size = size + byte_size(result.data)
    true = next_size <= 65_536
    :ok = SubInd.ack(handle, channel, result.next_cursor)

    if result.eof? do
      [result.data | chunks] |> Enum.reverse() |> IO.iodata_to_binary()
    else
      true = result.next_cursor > cursor
      output(handle, channel, result.next_cursor, [result.data | chunks], next_size)
    end
  end

  defp assert_result(value, expected) do
    true = value.result.root_exit in [{:code, 0}, {:windows_code, 0}]
    true = value.result.output_complete?

    true =
      value.result.cleanup in [{:confirmed, :root}, {:confirmed, :group}, {:confirmed, :strong}]

    true = value.stdout == Base.decode16!(expected["stdout_hex"], case: :lower)
    true = value.stderr == Base.decode16!(expected["stderr_hex"], case: :lower)
  end

  defp route(input) do
    fields =
      ~w(address port data_address data_port server_name certfile keyfile cacertfile profiles)a

    Map.new(fields, fn key -> {key, Map.fetch!(input, Atom.to_string(key))} end)
  end

  defp scope("root"), do: :root
  defp scope("group"), do: :group
  defp scope("strong"), do: :strong

  defp fixed_id(value) do
    <<_::128>> = id = Base.decode16!(value, case: :lower)
    false = id == <<0::128>>
    id
  end
end

Sub.PackageWitness.main(System.argv())
