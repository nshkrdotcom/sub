defmodule LocalConsumer.ReleaseCheck do
  @moduledoc false

  def run(namespace_dir, audit_dir, placement) do
    {:ok, _} = Application.ensure_all_started(:sub)
    priv = :code.priv_dir(:sub) |> to_string() |> Path.expand()
    entries = File.ls!(priv) |> Enum.sort()
    true = entries == ["installed-subd.json", "installed-subd_ind.json", "manifests"]

    {:ok, %{path: subd_path, sha256: subd_sha}} = SubCore.Host.Artifact.installed(:sub, "subd")
    {:ok, %{path: ind_path, sha256: ind_sha}} = SubCore.Host.Artifact.installed(:sub, "subd_ind")
    true = File.regular?(subd_path) and File.regular?(ind_path)
    true = byte_size(subd_sha) == 64 and byte_size(ind_sha) == 64

    # 1. Local Direct execution
    exe = System.find_executable("git") || System.find_executable("cmd") || "/bin/echo"

    args =
      if String.downcase(Path.basename(exe)) =~ "cmd",
        do: ["/c", "echo", "ok"],
        else: ["--version"]

    {:ok, %{result: %{root_exit: exit_status}}} =
      Sub.run(exe, args, timeout: 10_000, max_input_bytes: 0, max_output_bytes: 8192)

    true = exit_status in [{:code, 0}, {:windows_code, 0}]

    # 2. Local Independent execution (plan -> prepare -> connect -> start -> await -> capabilities)
    ns_hex = Path.basename(namespace_dir)
    ns_id = Base.decode16!(ns_hex, case: :lower)
    manifest = Path.join(priv, "installed-subd_ind.json") |> File.read!() |> JSON.decode!()

    Application.put_env(:sub, :independent_namespaces, [
      %{
        id: ns_id,
        path: Path.expand(namespace_dir),
        audit_dir: Path.expand(audit_dir),
        priv: priv,
        package_version: manifest["family_version"],
        sha256: manifest["sha256"],
        mode: :current
      }
    ])

    {:ok, client} = SubInd.Local.client()
    claim = :crypto.strong_rand_bytes(16)

    {:ok, anchor, raw} =
      SubInd.plan(client, ns_id, exe, args,
        session_id: :crypto.strong_rand_bytes(16),
        operation_id: :crypto.strong_rand_bytes(16),
        deadline_ms: 15_000,
        drain_timeout_ms: 2_000,
        stdout: :capture,
        stderr: :capture,
        output: %{bytes: 65_536, overflow: :block, retention_ms: 10_000}
      )

    case placement do
      :supported ->
        {:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
        {:ok, handle} = SubInd.connect(client, anchor, attach_id: claim, timeout: 10_000)
        {:ok, _status} = SubInd.start(handle, raw)
        {:ok, %{root_exit: ind_exit}} = SubInd.wait(handle, timeout: 10_000)
        true = ind_exit in [{:code, 0}, {:windows_code, 0}]
        {:ok, %{"recoverable" => true}} = SubInd.capabilities(client, ns_id)

      :restricted ->
        {:error,
         %{
           code: :outcome_unknown,
           stage: :bootstrap,
           retry: :reconcile,
           session_id: id,
           operation_id: op
         }} = SubInd.prepare(client, anchor, raw)

        true = id == anchor.handle.id and op == anchor.operation_id
    end

    # 3. Remote client validation also works in the same unified package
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

    {:ok, _} = SubRemote.client(route: {:agent, "h"}, routes: %{"h" => route})
    {:ok, _} = SubIndRemote.client(route: {:agent, "h"}, routes: %{"h" => route})

    IO.puts("LOCAL_CONSUMER_RELEASE_OK")
  end
end
