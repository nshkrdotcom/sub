defmodule SubInd.ConnectionTest do
  use ExUnit.Case, async: true
  @moduletag :network
  alias SubCore.Contract.Error
  alias SubCore.Wire
  alias SubInd.Runtime.{Connection, Ledger}

  setup_all do
    :ok = SubInd.Runtime.ensure_started()
  end

  setup do
    Process.flag(:trap_exit, true)
    grant = make_ref()
    assert :ok = Ledger.reserve(self(), grant)
    assert {:ok, owner} = Connection.start_link(self(), grant, %{})
    assert {:error, :invalid_activation} = Connection.activate(owner, grant)
    assert :ok = Ledger.register(self(), grant, owner)
    assert :ok = Ledger.activate(self(), grant, owner)
    assert :ok = Connection.activate(owner, grant)

    {:ok, listener} =
      :gen_tcp.listen(0, [:binary, packet: 4, active: false, ip: {127, 0, 0, 1}, reuseaddr: true])

    {:ok, port} = :inet.port(listener)
    test = self()

    peer =
      spawn(fn ->
        {:ok, socket} = :gen_tcp.accept(listener, 5000)
        send(test, {:accepted, self()})
        peer_loop(socket)
      end)

    {:ok, socket} =
      :gen_tcp.connect(
        {127, 0, 0, 1},
        port,
        [:binary, packet: 4, active: false, send_timeout: 5000],
        5000
      )

    assert_receive {:accepted, ^peer}, 5000
    :gen_tcp.close(listener)

    conn = %{
      adapter: :socket,
      transport: SubInd.Local.Transport.Socket,
      port: socket,
      controller: self(),
      request: 2,
      epoch: 1,
      event_pending: nil,
      subject:
        Wire.Frame.subject(%{namespace: <<1::128>>, id: <<2::128>>, incarnation: <<3::128>>})
    }

    :ok = :gen_tcp.controlling_process(socket, owner)
    :sys.replace_state(owner, &%{&1 | conn: conn, generation: 1})
    :ok = :inet.setopts(socket, active: :once)

    on_exit(fn ->
      Process.exit(owner, :kill)
      Process.exit(peer, :kill)
    end)

    {:ok, owner: owner, peer: peer, conn: conn}
  end

  test "progress budget is independent; stale timer and socket have no authority", c do
    token = make_ref()
    started = now()
    send(c.owner, {:run, token, {:request, 1, :ping, %{}}, started + 4000, nil})
    assert_receive {:io_submitted, owner, ^token}, 1000
    assert owner == c.owner
    frame = recv(c.peer)
    [{^token, :ping, _, timer}] = :sys.get_state(owner).pending
    remaining = Process.read_timer(timer)
    assert is_integer(remaining) and remaining + now() >= started + 5000
    # The progress timer belongs to the connection, not the caller. Deliver
    # unrelated expiry notifications directly; never wait for wall time.
    send(owner, {:wire_expired, make_ref()})
    send(owner, {:tcp_closed, :old_socket})
    assert :sys.get_state(owner).conn.request == 3
    reply(c.peer, frame, :pong, %{})
    assert_receive {:io_completed, ^owner, ^token, {:ok, %{}, _}, :connected}, 1000
    assert :sys.get_state(owner).pending == []

    later = make_ref()
    deadline = now() + 20_000
    send(owner, {:run, later, {:request, 1, :ping, %{}}, deadline, nil})
    assert_receive {:io_submitted, ^owner, ^later}, 1000
    frame = recv(c.peer)
    [{^later, :ping, _, timer}] = :sys.get_state(owner).pending
    remaining = Process.read_timer(timer)
    assert is_integer(remaining) and remaining + now() >= deadline
    reply(c.peer, frame, :pong, %{})
    assert_receive {:io_completed, ^owner, ^later, {:ok, %{}, _}, :connected}, 1000
  end

  test "a different carrier cannot forge an event for the current endpoint", c do
    token = make_ref()
    send(c.owner, {:run, token, {:request, 1, :ping, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^token}, 1000
    request = recv(c.peer)

    {:ok, forged} =
      Wire.encode(:pong, request.request, request.epoch, %{}, request.context, request.subject)

    send(c.owner, {:ssl, c.conn.port, forged})
    send(c.owner, {c.conn.port, {:data, forged}})
    assert [{^token, :ping, _, _}] = :sys.get_state(c.owner).pending
    refute_received {:io_completed, _, ^token, _, _}
    reply(c.peer, request, :pong, %{})
    assert_receive {:io_completed, _, ^token, {:ok, %{}, _}, :connected}, 1000
  end

  test "definite unsent failures retain sequence and the next valid request", c do
    for {kind, at, code} <- [
          {:removed, now() + 5000, :invalid_spec},
          {:ping, now() - 1, :timeout}
        ] do
      token = make_ref()
      send(c.owner, {:run, token, {:request, 1, kind, %{}}, at, nil})

      assert_receive {:io_completed, _, ^token,
                      {:error, %Error{code: ^code, detail: %{effect: :not_applied}}}, :connected},
                     1000

      refute_received {:io_submitted, _, ^token}
      assert :sys.get_state(c.owner).conn.request == 2
    end

    token = make_ref()
    send(c.owner, {:run, token, {:request, 1, :ping, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^token}, 1000
    frame = recv(c.peer)
    assert frame.request == 3
    reply(c.peer, frame, :pong, %{})
    assert_receive {:io_completed, _, ^token, {:ok, %{}, _}, :connected}, 1000
  end

  test "ordinary, stop and progress correlate independently without replacing another receipt",
       c do
    ordinary = make_ref()
    stop = make_ref()
    progress = make_ref()
    send(c.owner, {:run, ordinary, {:request, 1, :interrupt, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^ordinary}, 1000
    first = recv(c.peer)
    send(c.owner, {:run, stop, {:request, 1, :cancel, %{scope: :containment}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^stop}, 1000
    second = recv(c.peer)
    assert second.request == first.request + 1
    send(c.owner, {:run, progress, {:request, 1, :ping, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^progress}, 1000
    third = recv(c.peer)
    assert third.request == second.request + 1
    # Each class keeps its original request, even while another class settles.
    excess = make_ref()
    send(c.owner, {:run, excess, {:request, 1, :kill, %{}}, now() + 5000, nil})
    assert_receive {:io_completed, _, ^excess, {:error, %Error{code: :busy}}, :connected}, 1000
    assert length(:sys.get_state(c.owner).pending) == 3
    reply(c.peer, second, :reply, %{status: :ok, result: %{}})
    assert_receive {:io_completed, _, ^stop, {:ok, %{}, _}, :connected}, 1000
    assert List.keymember?(:sys.get_state(c.owner).pending, ordinary, 0)
    reply(c.peer, third, :pong, %{})
    assert_receive {:io_completed, _, ^progress, {:ok, %{}, _}, :connected}, 1000
    assert [{^ordinary, :interrupt, _, _}] = :sys.get_state(c.owner).pending
    reply(c.peer, first, :reply, %{status: :ok, result: %{}})
    assert_receive {:io_completed, _, ^ordinary, {:ok, %{}, _}, :connected}, 1000
    assert :sys.get_state(c.owner).pending == []
    refute is_nil(:sys.get_state(c.owner).conn)
  end

  test "duplicate event credit closes the real socket without granting another window", c do
    token = make_ref()
    send(c.owner, {:run, token, {:request, 1, :ping, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^token}, 1000
    frame = recv(c.peer)
    {:ok, event} = Wire.encode(:event, 0, 1, %{event_seq: 1}, frame.context, frame.subject)
    assert :ok = peer_call(c.peer, {:send, event})
    assert_receive {:io_event, _, 1, 1, %{"event_seq" => 1}}, 1000
    assert :sys.get_state(c.owner).conn.event_pending == 1
    assert :ok = peer_call(c.peer, {:send, event})

    assert_receive {:io_completed, _, ^token, {:error, %Error{code: :protocol_mismatch}},
                    :disconnected},
                   1000

    assert {:error, :closed} = peer_call(c.peer, :recv)
  end

  test "a correlated receipt precedes a failed rearm and its transport-down fact", c do
    token = make_ref()
    send(c.owner, {:run, token, {:request, 1, :ping, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^token}, 1000
    request = recv(c.peer)
    passive(c.owner)
    reply(c.peer, request, :pong, %{})
    close_before_delivery(c.owner)

    assert {:io_completed, _, ^token, {:ok, %{}, [_]}, :connected} = next_io(c.owner)
    assert {:io_down, _, 1, :rearm_failed} = next_io(c.owner)
    assert %{conn: nil, pending: []} = :sys.get_state(c.owner)
    send(c.owner, {:wire_expired, token})
    :sys.get_state(c.owner)
    refute_received {:io_completed, _, ^token, _, _}
    refute_received {:io_down, _, _, _}
  end

  test "failed rearm keeps the completed front and fails only the remaining stop", c do
    ordinary = make_ref()
    stop = make_ref()
    send(c.owner, {:run, ordinary, {:request, 1, :ping, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^ordinary}, 1000
    request = recv(c.peer)
    send(c.owner, {:run, stop, {:request, 1, :kill, %{}}, now() + 5000, nil})
    assert_receive {:io_submitted, _, ^stop}, 1000
    assert recv(c.peer).request == request.request + 1
    passive(c.owner)
    reply(c.peer, request, :pong, %{})
    close_before_delivery(c.owner)

    assert {:io_completed, _, ^ordinary, {:ok, %{}, [_]}, :connected} = next_io(c.owner)

    assert {:io_completed, _, ^stop, {:error, %Error{code: :unreachable, retry: :reconcile}},
            :disconnected} = next_io(c.owner)

    assert %{conn: nil, pending: []} = :sys.get_state(c.owner)
    refute_received {:io_completed, _, _, _, _}
    refute_received {:io_down, _, _, _}
  end

  test "an already validated event precedes a failed rearm and transport-down", c do
    passive(c.owner)

    {:ok, event} =
      Wire.encode(:event, 0, 1, %{event_seq: 1}, :binary.copy(<<1>>, 48), c.conn.subject)

    assert :ok = peer_call(c.peer, {:send, event})
    close_before_delivery(c.owner)

    assert {:io_event, _, 1, 1, %{"event_seq" => 1}} = next_io(c.owner)
    assert {:io_down, _, 1, :rearm_failed} = next_io(c.owner)
    assert %{conn: nil, pending: []} = :sys.get_state(c.owner)
    refute_received {:io_event, _, _, _, _}
    refute_received {:io_down, _, _, _}
  end

  defp passive(owner) do
    :sys.replace_state(owner, fn state ->
      :ok = :inet.setopts(state.conn.port, active: false)
      state
    end)
  end

  defp close_before_delivery(owner) do
    # Run at the real owner's receive boundary. The actual peer frame is
    # buffered before the local socket closes, so rearm fails deterministically.
    :sys.replace_state(owner, fn state ->
      socket = state.conn.port
      {:ok, raw} = :gen_tcp.recv(socket, 0, 5000)
      :ok = :gen_tcp.close(socket)
      {:noreply, next} = Connection.handle_info({:tcp, socket, raw}, state)
      next
    end)
  end

  defp next_io(owner) do
    receive do
      {tag, ^owner, _, _, _} = message when tag in [:io_completed, :io_event] -> message
      {:io_down, ^owner, _, _} = message -> message
    after
      1000 -> flunk("missing ordered connection observation")
    end
  end

  defp recv(peer) do
    {:ok, bytes} = peer_call(peer, :recv)
    {:ok, frame} = Wire.decode(bytes)
    frame
  end

  defp reply(peer, request, kind, value) do
    {:ok, frame} =
      Wire.encode(kind, request.request, request.epoch, value, request.context, request.subject)

    assert :ok = peer_call(peer, {:send, frame})
  end

  defp peer_call(peer, command) do
    ref = make_ref()
    send(peer, {self(), ref, command})

    receive do
      {^ref, result} -> result
    after
      6000 -> flunk("peer command did not settle")
    end
  end

  defp peer_loop(socket) do
    receive do
      {from, ref, :recv} ->
        send(from, {ref, :gen_tcp.recv(socket, 0, 5000)})
        peer_loop(socket)

      {from, ref, {:send, frame}} ->
        send(from, {ref, :gen_tcp.send(socket, frame)})
        peer_loop(socket)
    after
      10_000 -> :gen_tcp.close(socket)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
