defmodule CombinedConsumer.ApplicationChannelTest do
  use ExUnit.Case, async: true
  @moduletag :network

  @tag :tmp_dir
  test "Direct custody and captured diagnostics do not carry application traffic", %{tmp_dir: dir} do
    for diagnostics <- [:discard, :capture] do
      exercise(:direct, diagnostics, Path.join(dir, Atom.to_string(diagnostics)))
    end
  end

  @tag SubInd.Local.TestFixture.placement_tags(:requires_independent_placement)
  @tag :tmp_dir
  test "an Independent service keeps its application channel across control detach and takeover",
       %{
         tmp_dir: dir
       } do
    SubInd.Local.TestFixture.require_live_placement!()
    exercise(:independent, :capture, Path.join(dir, "independent"))
  end

  defp exercise(lifetime, diagnostics, marker) do
    fixture = SubInd.Local.TestFixture.path()
    token = Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)

    opts = [
      stdin: :closed,
      stdout: :discard,
      stderr: diagnostics,
      deadline_ms: 30_000,
      drain_timeout_ms: 2000,
      cancel_plan: [kill: 0],
      output: %{
        bytes: if(diagnostics == :capture, do: 1024, else: 0),
        overflow: :block,
        retention_ms: 5000
      }
    ]

    {api, handle, recovery} = launch(lifetime, fixture, ["application", marker, token], opts)

    try do
      # Published only after the child observes EOF and owns its listener.
      :ok = SubTest.Marker.wait!(fixture, marker, 1, 10_000)
      %{"port" => port} = marker |> File.read!() |> JSON.decode!()
      assert port in 1..65_535

      assert {:ok, %{pid: pid, stdin_closed?: true, stdin_close_requested?: false}} =
               api.status(handle)

      refused = connect!(port)
      assert :ok = :gen_tcp.send(refused, "invalid ping")
      assert {:error, :closed} = :gen_tcp.recv(refused, 0, 5000)
      :gen_tcp.close(refused)

      socket = connect!(port)
      assert call!(socket, token, "ping") == "pong"

      case recovery do
        nil ->
          :ok

        {client, anchor} ->
          {:ok, %{attachment_epoch: epoch}} = SubInd.status(handle)
          assert :ok = SubInd.disconnect(handle)
          assert call!(socket, token, "ping") == "pong"

          assert {:ok, ^handle} =
                   SubInd.reconnect(client, anchor,
                     expected_epoch: epoch,
                     attach_id: :crypto.strong_rand_bytes(16)
                   )

          assert {:error, _} =
                   SubInd.reconnect(client, anchor,
                     expected_epoch: epoch,
                     attach_id: :crypto.strong_rand_bytes(16)
                   )

          assert {:ok, %{pid: ^pid}} = SubInd.reconcile_start(handle)
      end

      # Application EOF is distinct from a broken execution-control route.
      :ok = :gen_tcp.close(socket)
      assert {:ok, %{pid: ^pid, phase: :running}} = api.status(handle)
      successor = connect!(port)

      try do
        assert call!(successor, token, "ping") == "pong"
        assert call!(successor, token, "stop") == "stopped"
      after
        :gen_tcp.close(successor)
      end

      assert {:ok, final} = api.wait(handle, timeout: 10_000)
      assert final.root_exit in [{:code, 0}, {:windows_code, 0}]
      assert {:confirmed, _} = final.cleanup
      assert final.output_complete?

      if diagnostics == :capture do
        {output, cursor} =
          Enum.reduce(api.stream(handle, :stderr, ack: :on_next), {<<>>, 0}, fn item,
                                                                                {bytes, _} ->
            assert item.gap == nil
            assert byte_size(bytes) + byte_size(item.data) <= 1024
            {bytes <> item.data, item.next_cursor}
          end)

        assert :ok = api.ack(handle, :stderr, cursor)
        assert String.starts_with?(output, "ready\n")
        assert String.contains?(output, "ping\n")
        assert byte_size(output) <= 1024
      else
        assert final.stream_summaries == %{}
      end

      assert :ok = api.forget(handle)
    after
      api.kill(handle)
      api.wait(handle, timeout: 10_000)
      api.forget(handle)
    end
  end

  defp launch(:direct, fixture, args, opts) do
    {:ok, handle} = Sub.spawn(fixture, args, opts)
    {Sub, handle, nil}
  end

  defp launch(:independent, fixture, args, opts) do
    namespace = SubInd.Local.TestFixture.private_dir!()
    namespace_id = namespace |> Path.basename() |> Base.decode16!(case: :lower)
    {:ok, client} = SubInd.Local.client()

    opts =
      Keyword.merge(opts,
        session_id: :crypto.strong_rand_bytes(16),
        operation_id: :crypto.strong_rand_bytes(16)
      )

    {:ok, anchor, raw} = SubInd.plan(client, namespace_id, fixture, args, opts)
    {:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
    {:ok, handle} = SubInd.connect(client, anchor, attach_id: :crypto.strong_rand_bytes(16))
    {:ok, _} = SubInd.start(handle, raw)
    {SubInd, handle, {client, anchor}}
  end

  defp connect!(port) do
    {:ok, socket} =
      :gen_tcp.connect(
        {127, 0, 0, 1},
        port,
        [:binary, active: false, packet: 4, packet_size: 256, send_timeout: 5000],
        5000
      )

    socket
  end

  defp call!(socket, token, command) do
    assert :ok = :gen_tcp.send(socket, token <> " " <> command)
    assert {:ok, response} = :gen_tcp.recv(socket, 0, 5000)
    response
  end
end
