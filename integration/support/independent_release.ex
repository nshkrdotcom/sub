defmodule SubConsumer.Independent do
  @moduledoc false

  def run(observe_sibling \\ fn -> :ok end) do
    namespace_path = System.fetch_env!("SUB_CONSUMER_NAMESPACE_DIR") |> Path.expand()
    audit = System.fetch_env!("SUB_CONSUMER_AUDIT_DIR") |> Path.expand()
    records = System.fetch_env!("SUB_CONSUMER_RECORD_DIR")
    namespace = namespace_path |> Path.basename() |> Base.decode16!(case: :lower)
    true = byte_size(namespace) == 16
    {:ok, %{sha256: digest}} = SubIndLocal.Artifacts.verified()
    priv = :code.priv_dir(:sub_ind_local) |> to_string() |> Path.expand()

    Application.put_env(:sub_ind_local, :independent_namespaces, [
      %{
        id: namespace,
        path: namespace_path,
        priv: priv,
        package_version: to_string(Application.spec(:sub_ind_local, :vsn)),
        sha256: digest,
        mode: :current,
        audit_dir: audit
      }
    ])

    {:ok, client} = SubIndLocal.client(host_id: "release-local")
    {executable, input} = command()
    session = :crypto.strong_rand_bytes(16)

    opts = [
      session_id: session,
      operation_id: :crypto.strong_rand_bytes(16),
      stdin: :pipe,
      stdout: :capture,
      stderr: :discard,
      deadline_ms: 30_000,
      drain_timeout_ms: 1000,
      output: %{bytes: 4096, overflow: :block, retention_ms: 5000}
    ]

    {:ok, anchor, raw} = SubInd.plan(client, namespace, executable, [], opts)
    attachment = :crypto.strong_rand_bytes(16)

    File.write!(
      Path.join(records, "original.json"),
      JSON.encode!(%{
        anchor: SubInd.Contract.RecoveryAnchor.portable(anchor),
        lease_ms: anchor.lease_ms,
        raw_start_b64: Base.encode64(raw),
        attach_id: Base.encode16(attachment, case: :lower)
      }),
      [:exclusive, :sync]
    )

    case System.fetch_env!("SUB_CONSUMER_EXPECT_PLACEMENT") do
      "live" ->
        {:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
        {:ok, handle} = SubInd.connect(client, anchor, attach_id: attachment)

        try do
          {:ok, _} = SubInd.start(handle, raw)
          {:ok, %{pid: pid, phase: :running, attachment_epoch: 1}} = SubInd.status(handle)
          :ok = observe_sibling.()
          :ok = SubInd.disconnect(handle)
          takeover = :crypto.strong_rand_bytes(16)

          File.write!(
            Path.join(records, "takeover.json"),
            JSON.encode!(%{expected_epoch: 1, attach_id: Base.encode16(takeover, case: :lower)}),
            [:exclusive, :sync]
          )

          {:ok, ^handle} =
            SubInd.reconnect(client, anchor, expected_epoch: 1, attach_id: takeover)

          {:ok, %{pid: ^pid, attachment_epoch: 2}} = SubInd.status(handle)
          :ok = observe_sibling.()
          :ok = finish(SubInd, handle, input)
          IO.puts("SUB_LOCAL_CONSUMER_LIVE_PASS")
          :ok
        after
          SubInd.kill(handle)
          SubInd.wait(handle, timeout: 10_000)
          SubInd.forget(handle)
        end

      "restricted" ->
        {:win32, _} = :os.type()

        {:error, %{code: :outcome_unknown, stage: :bootstrap, retry: :reconcile}} =
          SubInd.prepare(client, anchor, raw)

        sid = Base.encode16(session, case: :lower)
        generation = Base.encode16(anchor.handle.incarnation, case: :lower)

        {:ok,
         %{
           "rows" => [
             %{
               "session" => ^sid,
               "incarnation" => ^generation,
               "phase" => "reserved",
               "locked" => false
             }
           ]
         }} = SubInd.list(client, namespace)

        {:error, %{code: :unreachable}} =
          SubInd.connect(client, anchor, attach_id: attachment)

        :ok = observe_sibling.()
        IO.puts("SUB_LOCAL_CONSUMER_RESTRICTED_REFUSAL; original reserved debt retained")
        :ok
    end
  end

  def command do
    case :os.type() do
      {:unix, :linux} ->
        {"/usr/bin/sort", "zeta\nalpha\n"}

      {:win32, _} ->
        {Path.join(System.fetch_env!("SystemRoot"), "System32/sort.exe"), "zeta\r\nalpha\r\n"}
    end
  end

  def finish(api, handle, input) do
    {:ok, receipt} =
      api.write(handle, input, op_id: :crypto.strong_rand_bytes(16), expected_offset: 0)

    {:ok, %{state: :written, written_bytes: count}} = api.await_write(handle, receipt.op_id, 5000)
    true = count == byte_size(input)
    {:ok, _} = api.close_stdin(handle)
    {:ok, final} = api.wait(handle, timeout: 10_000)
    true = final.root_exit in [{:code, 0}, {:windows_code, 0}]
    {:confirmed, _} = final.cleanup
    true = final.output_complete?

    {output, cursor} =
      Enum.reduce(api.stream(handle, :stdout, ack: :on_next), {<<>>, 0}, fn item, {bytes, _} ->
        nil = item.gap
        true = byte_size(bytes) + byte_size(item.data) <= 4096
        {bytes <> item.data, item.next_cursor}
      end)

    ["alpha", "zeta"] = String.split(output, ["\r\n", "\n"], trim: true)
    # Auto-ACK releases preceding items. Explicitly release the consumed EOF item.
    :ok = api.ack(handle, :stdout, cursor)
    :ok = api.forget(handle)
    :ok
  end
end
