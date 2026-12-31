Code.require_file("../test_fixtures/foundation.exs", __DIR__)

defmodule Sub.Foundation.RemoteTest do
  use ExUnit.Case, async: true
  alias Sub.Foundation.RemoteFixture, as: F
  @moduletag :network
  @moduletag timeout: 90_000

  test "remote_direct_public_parity" do
    fixture = F.host!()
    handle = F.spawn!(fixture, "foundation-echo")
    try do
      cursor = F.read!(handle, "ready\n")
      assert {:ok, %{pid: pid, phase: :running}} = SubRemote.status(handle)
      assert {:ok, ^handle} = SubRemote.lookup(fixture.client, fixture.namespace, handle.id)
      first = <<0, 255, 1, 13, 10, "first">>
      second = :binary.copy(<<6, 7, 8, 9>>, 8192)
      first_operation = F.write!(handle, <<byte_size(first)::32, first::binary>>)
      cursor = F.read!(handle, first, cursor)
      second_operation = F.write!(handle, <<byte_size(second)::32, second::binary>>)
      cursor = F.read!(handle, second, cursor)
      assert first_operation != second_operation
      assert {:ok, %{pid: ^pid, phase: :running}} = Sub.status(handle)
      assert {:ok, binding} = SubRemote.bind(handle)
      assert {:ok, ticket} = SubRemote.submit(binding, :status, timeout: 5000)
      assert {:ok, %{pid: ^pid}} = SubRemote.await(ticket, 5000)
      assert :ok = SubRemote.unbind(binding)
      assert {:ok, _} = SubRemote.close_stdin(handle)
      result = F.finish!(handle)
      assert result.root_exit in [{:code, 0}, {:windows_code, 0}]
      assert result.output_complete?
      data = :binary.copy(<<0, 255>>, 100_000)
      assert {:ok, %{stdout: ^data, stderr: diagnostics, result: collected}} =
        SubRemote.run(fixture.client, fixture.namespace, fixture.profile, ["run-duplex"],
          input: data, max_input_bytes: byte_size(data), max_output_bytes: byte_size(data) + 300_000, timeout: 15_000)
      assert diagnostics == :binary.copy(<<0xAB>>, 300_000)
      assert collected.root_exit in [{:code, 7}, {:windows_code, 7}]
      assert {:confirmed, _} = collected.cleanup
      F.history!("remote_direct_public_parity", %{"host" => fixture.host, "root_pid" => pid,
        "session" => Base.encode16(handle.id, case: :lower), "same_session_calls" => 2,
        "cursor" => cursor, "run_bytes" => byte_size(data)},
        ["native fixture ready", "first exact echoed payload", "second exact echoed payload",
         "same original running PID", "explicit EOF", "native scope cleanup confirmed", "common Run collector cleanup confirmed"])
    after
      F.retire(handle)
    end
  end

  test "original_proof_loss_stops_exact_scope" do
    fixture = F.host!()
    original = F.spawn!(fixture, "run-wait", stdin: :closed, stdout: :discard)
    try do
      observer = F.spawn!(fixture, "watch-input")
      try do
        assert {:ok, %{pid: pid, phase: :running}} = SubRemote.status(original)
        F.write!(observer, <<pid::32>>)
        cursor = F.read!(observer, "ready\n")
        # The observer now owns the original pidfd/Windows wait handle. Recheck
        # while the original live root prevents PID reuse, then withhold proof.
        assert {:ok, %{pid: ^pid, phase: :running}} = SubRemote.status(original)
        assert {:ok, {Sub.Runtime, session, _, _} = binding} = SubRemote.bind(original)
        assert :ok = :sys.suspend(session)
        try do
          F.read!(observer, "exited\n", cursor)
        after
          :sys.resume(session)
          SubRemote.unbind(binding)
        end
        F.write!(observer, <<1>>)
        assert {:ok, _} = SubRemote.close_stdin(observer)
        observed = F.finish!(observer)
        assert observed.root_exit in [{:code, 0}, {:windows_code, 0}]
        result = F.finish!(original)
        assert result.root_exit != nil
        F.history!("original_proof_loss_stops_exact_scope", %{"host" => fixture.host,
          "root_pid" => pid, "session" => Base.encode16(original.id, case: :lower),
          "observation" => "original native OS wait handle signalled"},
          ["observer pinned original live root", "original client suspended", "remote root exit independently observed",
           "original client resumed", "original scope cleanup confirmed", "observer cleanup confirmed"])
      after
        F.retire(observer)
      end
    after
      F.retire(original)
    end
  end
end
