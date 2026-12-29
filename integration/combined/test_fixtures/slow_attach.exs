defmodule SubInd.SlowAttachWitness do
  @moduledoc false
  import ExUnit.Assertions
  alias SubCore.Contract.Error
  alias SubInd.Contract.Handle
  alias SubInd.Runtime.Ledger

  # The selected host has prepared the real original record. This listener
  # accepts a ClientHello but supplies no TLS response. No credential or peer
  # verification rule is bypassed; the handshake can only fail.
  def run(client, anchor) do
    handle = anchor.handle
    key = Handle.key(handle)
    assert {:ok, before} = SubInd.inspect(client, handle.namespace, handle.id)
    assert before["record"]["phase"] == "prepared"
    assert before["attachment_epoch"] == nil and before["attach_id"] == nil
    assert Registry.lookup(SubInd.Runtime.Registry, key) == []

    {:ok, listener} =
      :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}, reuseaddr: true])

    {:ok, port} = :inet.port(listener)
    hostile = %{client | route: %{client.route | address: "127.0.0.1", port: port}}
    observer = self()
    reference = make_ref()

    {peer, peer_monitor} =
      spawn_monitor(fn ->
        {:ok, socket} = :gen_tcp.accept(listener, 5000)
        {:ok, <<22>>} = :gen_tcp.recv(socket, 1, 5000)
        send(observer, {:client_hello, reference, self()})

        receive do
          {:release, ^reference} -> :gen_tcp.close(socket)
        after
          30_000 -> exit(:handshake_watchdog)
        end
      end)

    {caller, caller_monitor} =
      spawn_monitor(fn ->
        result =
          SubInd.connect(hostile, anchor,
            attach_id: :crypto.strong_rand_bytes(16),
            timeout: 30_000
          )

        send(observer, {:connect_result, reference, result})

        receive do
          {:finish, ^reference} -> :ok
        end
      end)

    {stopper, stopper_monitor} =
      spawn_monitor(fn ->
        receive do
          {:cancel, ^reference} ->
            result = SubInd.cancel(handle, timeout: 30_000)
            send(observer, {:stop_result, reference, result})
        end
      end)

    try do
      assert_receive {:client_hello, ^reference, ^peer}, 5000
      :gen_tcp.close(listener)
      [{actor, {^handle, _, ^anchor}}] = Registry.lookup(SubInd.Runtime.Registry, key)
      actor_monitor = Process.monitor(actor)
      state = :sys.get_state(actor)
      worker = state.worker
      worker_monitor = Process.monitor(worker)
      grant = state.grant
      assert %{action: {:connect, _, _}} = state.client.flight
      assert state.client.connection == nil
      assert Process.alive?(worker)

      # Admission of a stop is observable while the carrier is blocked. With
      # no authenticated attachment yet it cannot claim transmission or cleanup.
      send(stopper, {:cancel, reference})

      :ok =
        SubTest.Signals.await(
          actor,
          fn ->
            state = :sys.get_state(actor)

            if Enum.any?(
                 state.client.queue,
                 &match?(%{caller: ^stopper, op: {:control, :cancel, _}}, &1)
               ), do: {:ok, :ok}, else: false
          end,
          now() + 5000
        )

      state = :sys.get_state(actor)
      assert state.client.connection == nil and state.client.stop_flight == nil

      # Deliver each owner's actual timer event after causal admission. This
      # tests response progress without waiting for a wall-clock timeout to win.
      :ok = SubTest.Signals.expire_call!(actor, stopper)

      assert_receive {:stop_result, ^reference, {:error, %Error{code: :timeout, retry: :safe}}},
                     5000

      assert_receive {:DOWN, ^stopper_monitor, :process, ^stopper, :normal}, 5000
      :ok = SubTest.Signals.expire_call!(actor, caller)
      assert_receive {:connect_result, ^reference, {:error, %Error{code: :timeout}}}, 5000
      assert :sys.get_state(actor).client.active.abandoned?

      Process.exit(caller, :kill)
      assert_receive {:DOWN, ^caller_monitor, :process, ^caller, :killed}, 5000

      :ok =
        SubTest.Signals.await(
          actor,
          fn ->
            if is_nil(:sys.get_state(actor).client.owner), do: {:ok, :ok}, else: false
          end,
          now() + 5000
        )

      assert %{actor: ^actor, owner: ^worker, phase: :active} =
               :sys.get_state(Ledger).records[grant]

      assert Process.alive?(actor) and Process.alive?(worker)

      send(peer, {:release, reference})
      assert_receive {:DOWN, ^peer_monitor, :process, ^peer, :normal}, 5000
      assert_receive {:DOWN, ^actor_monitor, :process, ^actor, _}, 5000
      assert_receive {:DOWN, ^worker_monitor, :process, ^worker, _}, 5000

      :ok =
        SubTest.Signals.await(
          Process.whereis(Ledger),
          fn ->
            if Map.has_key?(:sys.get_state(Ledger).records, grant), do: false, else: {:ok, :ok}
          end,
          now() + 5000
        )

      assert Registry.lookup(SubInd.Runtime.Registry, key) == []
      refute_received {:connect_result, ^reference, _}
      refute_received {:stop_result, ^reference, _}

      assert {:ok, after_failure} = SubInd.inspect(client, handle.namespace, handle.id)
      assert after_failure == before
      :ok
    after
      send(peer, {:release, reference})
      :gen_tcp.close(listener)
      Process.exit(caller, :kill)
      Process.exit(stopper, :kill)
      Process.exit(peer, :kill)

      case Registry.lookup(SubInd.Runtime.Registry, key) do
        [{actor, {^handle, _, ^anchor}}] -> Process.exit(actor, :kill)
        [] -> :ok
      end
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
