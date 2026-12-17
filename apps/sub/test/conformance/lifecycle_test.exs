defmodule Sub.LifecycleTest do
  use ExUnit.Case, async: true
  alias Sub.Test.Fixture, as: F
  alias Sub.Contract.Error
  @moduletag :conformance

  test "direct session ignores inaccessible recovery state and has no disk record" do
    dir =
      Path.join(
        System.tmp_dir!(),
        "sub-unused-" <> Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
      )

    h = F.session(["hold"], state_dir: dir)
    assert {_, _} = F.read_until(h, :stdout, "READY")
    refute File.exists?(dir)
    assert {:ok, pid} = Sub.os_pid(h)
    assert pid > 0
    assert {:error, %Error{code: :timeout}} = Sub.wait(h, timeout: 20)
    assert {:ok, %{phase: :running}} = Sub.status(h)
    assert :ok = Sub.detach(h)
    assert {:ok, %{phase: :running}} = Sub.attach(h, owner: nil)
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, %{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
    refute File.exists?(dir)
  end

  test "forgotten direct handles cannot enter native recovery discovery" do
    dir = F.recovery_dir()
    h = F.session(["hold"], state_dir: dir)
    assert {_, _} = F.read_until(h, :stdout, "READY")
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, %{cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: 10_000)
    [{pid, {^h, _}}] = Registry.lookup(Sub.Runtime.Registry, {h.namespace, h.id})
    assert Map.has_key?(:sys.get_state(Sub.Runtime.Namespace).slots, pid)
    assert :ok = Sub.forget(h)
    refute Map.has_key?(:sys.get_state(Sub.Runtime.Namespace).slots, pid)
    assert {:error, %Error{code: :not_found}} = Sub.attach(h)
    assert {:error, %Error{code: :not_found}} = Sub.attach(h, state_dir: dir)
    refute File.exists?(dir)
  end

  test "monitors bound delivery and final result is queryable" do
    h = F.session(["hold"])
    assert {_, _} = F.read_until(h, :stdout, "READY")
    assert {:ok, ref} = Sub.monitor(h)
    assert_receive {:sub, ^ref, _, seq, %{tag: :snapshot}}, 1000
    assert {:ok, _} = Sub.close_stdin(h)
    assert {:ok, final} = Sub.wait(h, timeout: 10_000)
    refute_received {:sub, ^ref, _, _, _}
    assert :ok = Sub.ack_monitor(ref, seq)
    assert_receive {:sub, ^ref, _, _, %{tag: :finalized, snapshot: %{final: ^final}}}, 5000
    assert :ok = Sub.demonitor(ref)
  end

  test "lifecycle notifications reach an idle subscriber in sequence without wait or status" do
    h = F.session(["hold"])
    F.read_until(h, :stdout, "READY")
    assert {:ok, ref} = Sub.monitor(h)
    assert_receive {:sub, ^ref, _, seq, %{tag: :snapshot}}, 1000
    assert :ok = Sub.ack_monitor(ref, seq)
    assert {:ok, _} = Sub.close_stdin(h)
    final = await_final_event(ref, seq, System.monotonic_time(:millisecond) + 10_000)
    assert {:confirmed, _} = final.cleanup
    assert {:ok, ^final} = Sub.wait(h)
    assert :ok = Sub.demonitor(ref)
  end

  test "native cancellation records stage delivery outcomes" do
    h = F.session(["hold-no-stdin"], cancel_plan: [kill: 0])
    F.read_until(h, :stdout, "READY")
    assert {:ok, _} = Sub.cancel(h)
    assert {:ok, %{termination_reason: :cancelled}} = Sub.wait(h, timeout: 10_000)
    assert {:ok, snapshot} = Sub.status(h)

    assert [%{"stage" => "kill", "scope" => "containment", "outcome" => "delivered"}] =
             snapshot.pending_controls["outcomes"]
  end

  test "owner death requests native termination" do
    parent = self()

    owner =
      spawn(fn ->
        {:ok, h} = Sub.spawn(F.path(), ["hold"], cancel_plan: [kill: 0])
        send(parent, {:session, h})

        receive do
          :exit -> :ok
        end
      end)

    assert_receive {:session, h}, 10_000
    on_exit(fn -> F.cleanup(h) end)
    F.read_until(h, :stdout, "READY")
    ref = Process.monitor(owner)
    send(owner, :exit)
    assert_receive {:DOWN, ^ref, :process, ^owner, :normal}, 1000

    assert {:ok, %{termination_reason: :owner_down, cleanup: {:confirmed, _}}} =
             Sub.wait(h, timeout: 10_000)
  end

  test "native deadline and escalation do not require active polling" do
    h = F.session(["hold"], deadline_ms: 200, cancel_plan: [kill: 0])
    assert {:ok, result} = Sub.wait(h, timeout: 10_000)
    assert result.termination_reason == :deadline
    assert {:confirmed, _} = result.cleanup
  end

  test "root exit and containment cleanup are separately observed" do
    h = F.session(["descendant"], containment: :group, cancel_plan: [kill: 0])
    F.read_until(h, :stdout, "READY")
    F.send_bytes(h, "exit-root\n")
    assert {:ok, code} = Sub.wait(h, scope: :root, timeout: 10_000)
    assert code in [{:code, 0}, {:windows_code, 0}]
    assert {:ok, result} = Sub.wait(h, timeout: 10_000)
    assert {:confirmed, actual} = result.cleanup
    assert actual in [:group, :strong]
  end

  test "expired queued calls retain capacity until processed and cannot write late" do
    # Use a private recovery namespace so concurrent discovery tests cannot
    # submit observations against this session's admission counter.
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    [{pid, {^h, counter}}] = Registry.lookup(Sub.Runtime.Registry, {h.namespace, h.id})
    :ok = :sys.suspend(pid)

    try do
      tasks =
        for _ <- 1..64 do
          Task.async(fn -> Sub.write(h, "must not be sent", timeout: 1) end)
        end

      assert Enum.all?(Task.await_many(tasks, 10_000), fn result ->
               match?({:error, %Error{code: :timeout}}, result)
             end)

      assert :atomics.get(counter, 1) == 64
      assert {:error, %Error{code: :busy}} = Sub.write(h, "over capacity")
    after
      :ok = :sys.resume(pid)
    end

    assert :ok = await_capacity(counter, System.monotonic_time(:millisecond) + 5000)
    assert {:ok, %{accepted_input: 0}} = Sub.status(h)
    F.send_bytes(h, "actual")
    assert {:ok, _} = Sub.close_stdin(h)
    assert F.read_all(h, :stdout) == "actual"
    assert F.read_all(h, :stderr) == "actual"
  end

  test "a stalled transport cannot block caller deadlines or send a write after expiry" do
    # Use a private recovery namespace so concurrent discovery tests cannot
    # submit observations against this session's admission counter.
    dir = F.recovery_dir()
    on_exit(fn -> File.rm_rf!(dir) end)
    h = F.session(["echo"], lifetime: :recover, state_dir: dir)
    [{pid, {^h, slots}}] = Registry.lookup(Sub.Runtime.Registry, {h.namespace, h.id})
    worker = :sys.get_state(pid).worker
    assert :erlang.suspend_process(worker)

    try do
      caller = Task.async(fn -> Sub.write(h, "expired", timeout: 1000) end)
      assert {:error, %Error{code: :timeout}} = Task.await(caller, 5000)
      client = :sys.get_state(pid).client
      refute Enum.any?(client.queue, &match?({:write, _, _}, &1.op))

      if client.active && match?({:write, _, _}, client.active.op) do
        assert client.active.abandoned?
        assert :atomics.get(slots, 1) == 1
      else
        assert :atomics.get(slots, 1) == 0
      end
    after
      :erlang.resume_process(worker)
    end

    assert :ok = await_capacity(slots, System.monotonic_time(:millisecond) + 5000)
    assert {:ok, %{phase: :running, accepted_input: 0}} = Sub.status(h)
    F.send_bytes(h, "actual")
    assert {:ok, _} = Sub.close_stdin(h)
    assert F.read_all(h, :stdout) == "actual"
    assert F.read_all(h, :stderr) == "actual"
  end

  test "completed direct handles do not occupy live admission slots" do
    for _ <- 1..40 do
      assert {:ok, result, %{stdout: <<>>, stderr: <<>>}} = Sub.run(F.path(), ["exit", "0"])
      assert {:ok, h} = Sub.lookup(result.id)
      on_exit(fn -> F.cleanup(h) end)
      assert {:ok, ^result} = Sub.wait(h)
    end
  end

  defp await_final_event(ref, previous, deadline) do
    remaining = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:sub, ^ref, _, seq, event} ->
        assert seq > previous
        assert event.snapshot.event_seq == seq
        assert :ok = Sub.ack_monitor(ref, seq)

        case event do
          %{tag: :finalized, snapshot: %{final: final}} -> final
          _ -> await_final_event(ref, seq, deadline)
        end
    after
      remaining -> flunk("final lifecycle event was not delivered")
    end
  end

  defp await_capacity(counter, deadline) do
    cond do
      :atomics.get(counter, 1) == 0 ->
        :ok

      System.monotonic_time(:millisecond) >= deadline ->
        flunk("session did not release expired admissions")

      true ->
        :erlang.yield()
        await_capacity(counter, deadline)
    end
  end

  test "spawn telemetry reports outcome without exposing command data" do
    tag = make_ref()
    handler = {__MODULE__, tag}

    :ok =
      :telemetry.attach(
        handler,
        [:sub, :spawn, :stop],
        &__MODULE__.capture_spawn/4,
        {self(), tag}
      )

    on_exit(fn -> :telemetry.detach(handler) end)
    marker = "private-" <> Base.encode16(:crypto.strong_rand_bytes(16))
    h = F.session(["args", marker], env: %{"SUB_PRIVATE_VALUE" => marker})
    assert_receive {^tag, %{duration: duration}, metadata}, 1000
    assert is_integer(duration) and duration >= 0
    assert metadata.outcome == :ok
    assert metadata.stage == :spawn
    assert metadata.credential_mode == :current
    assert Map.keys(metadata) |> Enum.sort() == [:credential_mode, :outcome, :platform, :stage]
    refute inspect(metadata) =~ marker
    assert {:ok, _} = Sub.wait(h, timeout: 10_000)
  end

  def capture_spawn(_event, measurements, metadata, {owner, tag}) do
    if self() == owner, do: send(owner, {tag, measurements, metadata})
  end

  test "parallel independent sessions preserve data and identities" do
    tasks =
      for n <- 1..8 do
        Task.async(fn ->
          {:ok, result, %{stdout: out}} = Sub.run(F.path(), ["args", Integer.to_string(n)])
          assert JSON.decode!(String.trim(out)) == [Integer.to_string(n)]
          {:ok, h} = Sub.lookup(result.id)
          assert :ok = Sub.forget(h)
          result.id
        end)
      end

    assert length(Enum.uniq(Task.await_many(tasks, 30_000))) == 8
  end
end
