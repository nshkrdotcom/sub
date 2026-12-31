# Explicit two-host test. The launcher owns the disposable PKI, service,
# private namespace and marker. Never point this at a deployed namespace.
# The approved worker profile must supply SUB_STARTUP_TOKEN to the fixture.
# On "retire", wait for the native lifetime lock before replying "continue".
# The controller starts its declared OTP TLS dependencies in both local and remote releases.
Code.require_file("../../../core/sub_core/test_support/signals.exs", __DIR__)
Code.require_file("slow_attach.exs", __DIR__)

defmodule RemoteWitness do
  alias SubInd, as: I
  alias SubInd.Contract.RecoveryAnchor
  alias SubIndRemote.Agent
  defp id, do: :crypto.strong_rand_bytes(16)
  defp hex(b), do: Base.encode16(b, case: :lower)

  defp claim(c, n) do
    %{
      client: c,
      mode: if(n == 0, do: "connect", else: "takeover"),
      expected_epoch: if(n > 0, do: to_string(n)),
      attach_id: hex(id()),
      trace: nil
    }
  end

  # Discard the receipt body after the server has dispatched its reply.
  defp cut(c, a, method, fields) do
    r = c.route

    {:ok, s} =
      :ssl.connect(
        String.to_charlist(r.address),
        r.port,
        [
          :binary,
          active: false,
          verify: :verify_peer,
          server_name_indication: String.to_charlist(r.server_name),
          versions: [:"tlsv1.3"],
          alpn_advertised_protocols: ["sub-agent-control/2"],
          certfile: String.to_charlist(r.certfile),
          keyfile: String.to_charlist(r.keyfile),
          cacertfile: String.to_charlist(r.cacertfile)
        ],
        5000
      )

    body =
      Map.merge(fields, %{
        host_id: c.host,
        namespace_id: hex(a.handle.namespace),
        lease_ms: a.lease_ms,
        anchor: RecoveryAnchor.portable(a)
      })

    send_packet(
      s,
      JSON.encode!(%{
        v: 2,
        kind: "request",
        method: method,
        call_id: hex(id()),
        budget_ms: 10_000,
        trace: %{
          trace_id: hex(id()),
          span_id: hex(:crypto.strong_rand_bytes(8)),
          parent_span_id: nil
        },
        body: body
      })
    )

    drop_body(s)
  end

  defp send_packet(s, bin), do: :ok = :ssl.send(s, <<byte_size(bin)::32, bin::binary>>)

  defp drop_body(s) do
    {:ok, <<len::32>>} = :ssl.recv(s, 4, 10_000)
    true = len > 0
    :ssl.close(s, 0)
  end

  defp race(c, a, epoch) do
    parent = self()

    tasks =
      for _ <- 1..2 do
        Task.async(fn ->
          race_claim(c, epoch, a, parent)
        end)
      end

    for %{pid: pid} <- tasks do
      receive do
        {:ready, ^pid} -> :ok
      after
        5000 -> raise "claim setup"
      end
    end

    for t <- tasks, do: send(t.pid, :go)
    receipts = List.flatten(Task.await_many(tasks, 15_000))

    {:ok, %{"attachment_epoch" => observed, "attach_id" => winner}} =
      I.inspect(c, a.handle.namespace, a.handle.id)

    true = observed == Integer.to_string(epoch + 1)
    [^winner] = receipts
    winner
  end

  defp race_claim(c, epoch, a, parent) do
    k = claim(c, epoch)
    send(parent, {:ready, self()})

    receive do
      :go -> :ok
    after
      5000 -> raise "claim barrier"
    end

    case Agent.attach(
           a,
           k,
           System.monotonic_time(:millisecond) + 10_000,
           System.monotonic_time(:millisecond) + 10_000,
           self()
         ) do
      {:ok, _, conn} ->
        I.Transport.close(conn)
        [k.attach_id]

      {:error, _} ->
        []
    end
  end

  # Invoke this witness from a MIX_ENV=test build, so the private boundary
  # clock is present. It never changes production clock/deadline semantics.
  defp deadline_cuts(c, a, raw) do
    key = {SubAgent.Exchange, :clock, self()}
    at = System.monotonic_time(:millisecond) + 10_000

    try do
      for boundary <- [:tls_options, :connect, :encode, :native_budget, :before_send] do
        :persistent_term.put(key, fn stage ->
          if stage == boundary, do: at + 60_000, else: System.monotonic_time(:millisecond)
        end)

        {:error,
         %{
           code: :timeout,
           retry: :safe,
           operation_id: op,
           detail: %{boundary: ^boundary, effect: :not_applied}
         }} =
          Agent.call(c, {:prepare, a, raw}, [], at)

        true = op == a.operation_id
      end

      :persistent_term.put(key, fn stage ->
        if stage == :response, do: at + 60_000, else: System.monotonic_time(:millisecond)
      end)

      {:error,
       %{
         code: :timeout,
         retry: :reconcile,
         operation_id: op,
         detail: %{boundary: :response, effect: :possible}
       }} =
        Agent.call(c, {:prepare, a, raw}, [], at)

      true = op == a.operation_id
    after
      :persistent_term.erase(key)
    end
  end

  defp transfer_cut(c, ns, opts, marker) do
    opts = Keyword.merge(opts, session_id: id(), operation_id: id())
    {:ok, a, raw} = I.plan(c, ns, {:profile, "worker"}, ["echo", marker], opts)
    {:ok, ^a} = I.prepare(c, a, raw)
    k = claim(c, 0)
    at = System.monotonic_time(:millisecond) + 10_000
    key = {SubAgent.Exchange, :clock, self()}

    :persistent_term.put(key, fn boundary ->
      if boundary == :attach_transfer,
        do: at + 60_000,
        else: System.monotonic_time(:millisecond)
    end)

    try do
      {:error,
       %{
         code: :timeout,
         retry: :reconcile,
         operation_id: op,
         detail: %{boundary: :attach_transfer, effect: :possible}
       }} =
        Agent.attach(a, k, at, at, self())

      true = op == a.operation_id
    after
      :persistent_term.erase(key)
    end

    {:ok,
     %{"record" => %{"phase" => "prepared"}, "attachment_epoch" => "1", "attach_id" => claim_id}} =
      I.inspect(c, ns, a.handle.id)

    true = claim_id == k.attach_id
    operation = [operation_id: a.operation_id, reason: "terminal transfer witness"]

    {:ok, %{"disposition" => "never_started", "record_held" => true} = receipt} =
      I.reclaim(c, ns, a.handle.id, a.handle.incarnation, operation)

    {:ok, ^receipt} = I.reclaim(c, ns, a.handle.id, a.handle.incarnation, operation)

    # This is the first record in the namespace. The target waits on its
    # native lifetime lock, rather than assuming reclaim retired the owner.
    IO.puts("retire")
    "continue" = String.trim(IO.gets(""))

    original = SubInd.Contract.RecoveryAnchor.portable(a)
    lease = a.lease_ms

    {:ok,
     %{
       "record" => %{"phase" => "never_started", "locked" => false},
       "anchor" => ^original,
       "lease_ms" => ^lease,
       "attachment_epoch" => nil,
       "attach_id" => nil
     }} =
      I.inspect(c, ns, a.handle.id)

    IO.puts("transfer expiry reconciled without START")
  end

  def run(["closed", dir, address, port, data_address, data_port, server_name, ns, closed_pin, pipe_pin, scope, marker, token]) do
    {:ok, _} = Application.ensure_all_started(:sub)
    host = "exec.test"

    route = %{
      address: address,
      port: String.to_integer(port),
      data_address: data_address,
      data_port: String.to_integer(data_port),
      server_name: server_name,
      profiles: %{"closed-worker" => closed_pin, "pipe-worker" => pipe_pin},
      cacertfile: Path.join(dir, "peer.pem"),
      keyfile: Path.join(dir, "client.key"),
      certfile: Path.join(dir, "client.pem")
    }

    {:ok, client} = SubIndRemote.client(route: {:agent, host}, routes: %{host => route})
    {:ok, direct} = SubRemote.client(route: {:agent, host}, routes: %{host => route})
    namespace = Base.decode16!(ns, case: :lower)
    nil = Process.whereis(SubInd.Runtime.Root)

    direct_options = [timeout: 5000, stdin: :closed, stdout: :capture, stderr: :capture,
      deadline_ms: 30_000, drain_timeout_ms: 2000, cancel_plan: [kill: 0],
      output: %{bytes: 65_536, overflow: :block, retention_ms: 30_000}]
    {:error, %{code: :unauthorized, retry: :never}} =
      SubRemote.spawn(direct, namespace, "pipe-worker", ["run-eof"], direct_options)
    {:ok, handle} = SubRemote.spawn(direct, namespace, "closed-worker", ["run-eof"], direct_options)
    {:ok, %{cleanup: {:confirmed, _}, root_exit: {_, 0}, output_complete?: true}} =
      SubRemote.wait(handle, timeout: 10_000)
    for channel <- [:stdout, :stderr] do
      {:ok, %{data: "", eof?: true, gap: nil}} = SubRemote.read(handle, channel, 0)
    end
    :ok = SubRemote.forget(handle)

    nil = Process.whereis(SubInd.Runtime.Root)
    IO.puts("Remote Direct confirmed without Independent activation")

    containment =
      case scope do
        "root" -> :root
        "group" -> :group
        "strong" -> :strong
      end

    opts = [
      session_id: id(),
      operation_id: id(),
      stdin: :closed,
      stdout: :discard,
      stderr: :capture,
      deadline_ms: 60_000,
      drain_timeout_ms: 2000,
      containment: containment,
      output: %{bytes: 1024, overflow: :block, retention_ms: 30_000}
    ]

    args = ["application", marker, token]

    # Both pinned profiles allow these exact arguments. Only the closed profile
    # grants EOF-at-launch, and a refused plan cannot reserve this identity.
    {:error, _} = I.plan(client, namespace, {:profile, "pipe-worker"}, args, opts)
    {:ok, %{"record" => nil}} = I.inspect(client, namespace, opts[:session_id])

    {:ok, anchor, raw} = I.plan(client, namespace, {:profile, "closed-worker"}, args, opts)
    %{"stdin" => "closed", "stdout" => "discard", "stderr" => "capture"} = JSON.decode!(raw)
    changed = raw |> JSON.decode!() |> Map.put("stdin", "pipe") |> JSON.encode!()
    {:error, _} = I.prepare(client, anchor, changed)
    {:ok, %{"record" => nil}} = I.inspect(client, namespace, anchor.handle.id)
    attachment = id()

    File.write!(
      Path.join(dir, "closed-#{hex(anchor.handle.id)}.json"),
      JSON.encode!(%{
        anchor: RecoveryAnchor.portable(anchor),
        lease_ms: anchor.lease_ms,
        raw_start_b64: Base.encode64(raw),
        attach_id: hex(attachment)
      }),
      [:exclusive, :sync]
    )

    {:ok, ^anchor} = I.prepare(client, anchor, raw)
    {:ok, handle} = I.connect(client, anchor, attach_id: attachment)
    {:ok, _} = I.start(handle, raw)
    {:ok, %{pid: pid, stdin_closed?: true, stdin_close_requested?: false}} = I.status(handle)
    :ok = application_ready(handle, 0, <<>>)

    # The launcher obtains the atomically published marker on the execution
    # host and supplies an explicitly permitted/forwarded application endpoint.
    IO.puts("application-endpoint #{marker}")

    %{"address" => app_address, "port" => app_port} =
      IO.gets("") |> String.trim() |> JSON.decode!()

    true = is_binary(app_address) and app_port in 1..65_535
    rejected = application_socket(app_address, app_port)
    :ok = :gen_tcp.send(rejected, "invalid ping")
    {:error, :closed} = :gen_tcp.recv(rejected, 0, 5000)
    :gen_tcp.close(rejected)

    socket = application_socket(app_address, app_port)
    "pong" = application_call(socket, token, "ping")
    :ok = I.disconnect(handle)
    "pong" = application_call(socket, token, "ping")
    {:ok, ^handle} = I.reconnect(client, anchor, expected_epoch: 1, attach_id: id())
    {:error, _} = I.reconnect(client, anchor, expected_epoch: 1, attach_id: id())
    {:ok, %{pid: ^pid, attachment_epoch: 2}} = I.status(handle)
    :gen_tcp.close(socket)
    {:ok, %{pid: ^pid, phase: :running}} = I.status(handle)
    socket = application_socket(app_address, app_port)

    try do
      "pong" = application_call(socket, token, "ping")
      "stopped" = application_call(socket, token, "stop")
    after
      :gen_tcp.close(socket)
    end

    {:ok, final} = I.wait(handle, timeout: 10_000)
    true = final.root_exit in [{:code, 0}, {:windows_code, 0}]
    {:confirmed, ^containment} = final.cleanup
    true = final.output_complete?

    {diagnostics, cursor} =
      Enum.reduce(I.stream(handle, :stderr, ack: :on_next), {<<>>, 0}, fn item, {bytes, _} ->
        nil = item.gap
        true = byte_size(bytes) + byte_size(item.data) <= 1024
        {bytes <> item.data, item.next_cursor}
      end)

    true = String.starts_with?(diagnostics, "ready\n")
    :ok = I.ack(handle, :stderr, cursor)
    :ok = I.forget(handle)
    IO.puts("closed stdin, independent control and hybrid application channel confirmed")
  end

  def run([dir, address, port, data_address, data_port, server_name, ns, digest, scope, marker]) do
    {:ok, _} = Application.ensure_all_started(:ssl)
    {:ok, _} = Application.ensure_all_started(:sub)
    host = "exec.test"

    route = %{
      address: address,
      port: String.to_integer(port),
      data_address: data_address,
      data_port: String.to_integer(data_port),
      server_name: server_name,
      profiles: %{"worker" => digest},
      cacertfile: Path.join(dir, "peer.pem"),
      keyfile: Path.join(dir, "client.key"),
      certfile: Path.join(dir, "client.pem")
    }

    {:ok, c} = SubIndRemote.client(route: {:agent, host}, routes: %{host => route})
    ns = Base.decode16!(ns, case: :lower)
    scope = if scope == "strong", do: :strong, else: :root
    sid = id()

    opts = [
      session_id: sid,
      operation_id: id(),
      claim_ms: 30_000,
      deadline_ms: 60_000,
      drain_timeout_ms: 2000,
      containment: scope,
      output: %{bytes: 262_144, overflow: :block, retention_ms: 30_000}
    ]

    args = ["echo", marker]
    {:ok, t} = I.submit(c, {:plan, ns, {:profile, "worker"}, args}, opts)
    {:ok, a, raw} = I.await(t, 5000)
    {:ok, %{"agent_instance_id" => instance}} = I.capabilities(c, ns)
    {:error, _} = I.plan(c, ns, {:profile, "worker"}, ["unknown"], opts)

    {:error, _} =
      I.plan(
        put_in(c.route.profiles["worker"], String.duplicate("0", 64)),
        ns,
        {:profile, "worker"},
        args,
        opts
      )

    {:error, _} = I.list(%{c | host: "wrong.test"}, ns)

    {:error, _} =
      I.list(
        %{
          c
          | route: %{
              route
              | certfile: Path.join(dir, "other.pem"),
                keyfile: Path.join(dir, "other.key")
            }
        },
        ns
      )

    {:error, _} =
      Agent.call(
        c,
        {:prepare, a, raw <> " "},
        [],
        System.monotonic_time(:millisecond) + 5000
      )

    {:ok, %{"capacity" => %{"resident" => 0}}} = I.admission(c, ns)
    IO.puts("policy verified")

    lease_opts =
      Keyword.merge(opts,
        detach_policy: :terminate_on_lease_expiry,
        lease_ms: 2500,
        output: %{bytes: 4096, overflow: :block, retention_ms: 30_000}
      )

    transfer_cut(c, ns, lease_opts, marker <> ".transfer")
    {:error, _} = I.prepare(c, %{a | lease_ms: 4000}, raw)
    {:ok, %{"record" => nil}} = I.inspect(c, ns, sid)
    deadline_cuts(c, a, raw)
    cut(c, a, "prepare", %{raw_start_b64: Base.encode64(raw)})
    portable = RecoveryAnchor.portable(a)

    {:ok,
     %{"record" => %{"phase" => "prepared"}, "anchor" => ^portable, "attachment_epoch" => nil}} =
      I.inspect(c, ns, sid)

    :ok = SubInd.SlowAttachWitness.run(c, a)

    :ok = cut_start(c, a, raw)

    {:ok, %{"record" => %{"phase" => "sealed"}, "attachment_epoch" => "1"}} =
      I.inspect(c, ns, sid)

    # An error returned after a native takeover would already have displaced the owner.
    {:error, _} = I.reconnect(c, %{a | lease_ms: 4000}, expected_epoch: 1, attach_id: id())
    {:ok, %{"attachment_epoch" => "1"}} = I.inspect(c, ns, sid)
    lost = hex(id())
    cut(c, a, "attach", %{mode: "takeover", expected_epoch: "1", attach_id: lost})
    {:ok, %{"attachment_epoch" => "2", "attach_id" => ^lost}} = I.inspect(c, ns, sid)
    winner = race(c, a, 2)
    {:ok, %{"attachment_epoch" => "3", "attach_id" => ^winner}} = I.inspect(c, ns, sid)

    {:error, _} =
      Agent.attach(
        a,
        claim(c, 2),
        System.monotonic_time(:millisecond) + 5000,
        System.monotonic_time(:millisecond) + 5000,
        self()
      )

    {:ok, h} = I.reconnect(c, a, expected_epoch: 3, attach_id: id())
    {:ok, %{pid: pid}} = I.reconcile_start(h)
    true = is_integer(pid)
    {:error, _} = I.start(h, raw)
    {:ok, ref} = I.bind(h)
    op = id()
    data = :binary.copy(<<255, 0, 172, 1>>, 16_384)
    {:ok, write} = I.submit(ref, {:write, data, [op_id: op, expected_offset: 0]}, timeout: 5000)
    {:ok, _} = I.await(write, 5000)
    {:ok, _} = I.await_write(h, op, 5000)
    {:ok, %{"attachment_epoch" => "4", "attach_id" => prior}} = I.inspect(c, ns, sid)
    IO.puts("restart #{pid}")
    "continue" = String.trim(IO.gets(""))
    {:ok, %{"agent_instance_id" => next}} = I.capabilities(c, ns)
    true = next != instance
    {:ok, %{"attachment_epoch" => "4", "attach_id" => ^prior}} = I.inspect(c, ns, sid)
    {:ok, ^h} = I.reconnect(c, a, expected_epoch: 4, attach_id: id())
    {:ok, %{pid: ^pid, accepted_input: 65_536}} = I.reconcile_start(h)
    {:ok, _} = I.write_status(h, op)
    {:ok, _} = I.close_stdin(h)
    {:ok, %{root_exit: {type, 42}, cleanup: {:confirmed, ^scope}}} = I.wait(h, timeout: 10_000)
    true = type in [:windows_code, :code]

    for {ch, bin} <- [stdout: data, stderr: <<0, 255, 13, 10, "err">>] do
      out = for r <- I.stream(h, ch, ack: :on_next), into: <<>>, do: r.data || <<>>
      true = out == bin
    end

    :ok = I.forget(h)

    # Forget awaits durable settlement, not expiry of final retention.
    {:ok, %{"record" => %{"phase" => "settled"}}} = I.inspect(c, ns, sid)

    IO.puts("retained #{pid} bytes 65536 exit 42 #{scope}")

    opts = Keyword.merge(lease_opts, session_id: id(), operation_id: id())
    {:ok, b, bytes} = I.plan(c, ns, {:profile, "worker"}, ["flood", marker <> ".flood"], opts)
    {:ok, ^b} = I.prepare(c, b, bytes)
    {:ok, f} = I.connect(c, b, attach_id: id())
    {:ok, _} = I.start(f, bytes)
    {:ok, %{data: <<165>>}} = I.read(f, :stdout, 0, max_bytes: 1)
    {:ok, receipt} = I.renew(f, 1)
    {:ok, ^receipt} = I.renew(f, 1)
    {:error, _} = I.renew(f, 3)
    :ok = I.disconnect(f)
    {:ok, ^f} = I.reconnect(c, b, expected_epoch: 1, attach_id: id())
    {:ok, %{cleanup: {:confirmed, ^scope}}} = I.wait(f, timeout: 12_000)
    {:ok, %{lease: :expired}} = I.status(f)
    {:error, _} = I.renew(f, 1)
    {:error, _} = I.write(f, "x", op_id: id(), expected_offset: 0)
    {:ok, %{"count" => 3}} = I.list(c, ns)
    IO.puts("expiry confirmed #{scope}")
  end

  defp cut_start(client, anchor, raw) do
    {:ok, handle} = I.connect(client, anchor, attach_id: id())
    [{actor, {^handle, _, ^anchor}}] = Registry.lookup(SubInd.Runtime.Registry, SubInd.Contract.Handle.key(handle))
    worker = :sys.get_state(actor).worker
    observer = self()
    key = {SubInd.Transport, worker}
    :persistent_term.put(key, fn conn, kind, deadline ->
      if kind == :start do
        socket = conn.port
        receive do
          {:ssl, ^socket, bytes} = message ->
            {:ok, frame} = SubCore.Wire.decode(bytes)
            case SubCore.Wire.response(conn, :start, frame) do
              {:ok, %{"status" => _}, _, _} -> raise "unexpected nested START envelope"
              {:ok, %{"pid" => pid}, _, _} when is_integer(pid) ->
                send(observer, {:actual_start_reply_cut, self(), frame.request, pid})
                SubInd.Transport.close(conn)
              _ -> send(self(), message)
            end
          {:ssl_closed, ^socket} = message -> send(self(), message)
          {:ssl_error, ^socket, _} = message -> send(self(), message)
        after
          max(0, deadline - System.monotonic_time(:millisecond)) -> raise "original START cut deadline"
        end
      end
    end)
    try do
      task = Task.async(fn -> I.start(handle, raw, timeout: 10_000) end)
      receive do
        {:actual_start_reply_cut, ^worker, request, pid} when request > 0 and pid > 0 -> :ok
      after
        10_000 -> raise "missing actual correlated START reply"
      end
      {:error, %{retry: :reconcile}} = Task.await(task, 12_000)
      :ok = I.disconnect(handle)
    after
      :persistent_term.erase(key)
    end
  end

  defp application_socket(address, port) do
    {:ok, socket} =
      :gen_tcp.connect(
        String.to_charlist(address),
        port,
        [:binary, active: false, packet: 4, packet_size: 256, send_timeout: 5000],
        5000
      )

    socket
  end

  defp application_call(socket, token, command) do
    :ok = :gen_tcp.send(socket, token <> " " <> command)
    {:ok, response} = :gen_tcp.recv(socket, 0, 5000)
    response
  end

  defp application_ready(_, _, "ready\n"), do: :ok

  defp application_ready(handle, offset, prefix) when byte_size(prefix) < 6 do
    {:ok, %{data: bytes, next_cursor: next, gap: nil, eof?: false}} =
      I.read(handle, :stderr, offset, max_bytes: 6 - byte_size(prefix))

    true = byte_size(bytes) > 0
    application_ready(handle, next, prefix <> bytes)
  end
end

RemoteWitness.run(System.argv())
