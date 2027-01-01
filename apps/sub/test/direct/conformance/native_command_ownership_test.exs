defmodule Sub.NativeCommandOwnershipTest do
  use ExUnit.Case, async: true
  alias SubCore.Host.NativeCommand

  test "caller timeout and original EOF retain the command until actual exit and worker DOWN" do
    {:ok, listener} =
      :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}, reuseaddr: true])

    {:ok, {_, port}} = :inet.sockname(listener)
    token = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    observer = self()
    end_at = System.monotonic_time(:millisecond) + 2_000

    result =
      Task.async(fn ->
        NativeCommand.run_external(
          Sub.TestFixture.path(),
          ["held-command", Integer.to_string(port), token],
          end_at,
          max_bytes: 1024,
          observer: observer
        )
      end)

    {:ok, control} = :gen_tcp.accept(listener, 5_000)

    on_exit(fn ->
      :gen_tcp.close(control)
      :gen_tcp.close(listener)
    end)

    assert {:ok, ^token} = :gen_tcp.recv(control, 32, 5_000)

    assert_receive {:native_command_ownership, ticket, :entered,
                    %{worker: worker, port: native_port, deadline: ^end_at}},
                   5_000

    assert {:error, %{reason: :probe_timeout, effect: :possible}} = Task.await(result, 5_000)

    # Independent control owns a causal process-exit gate; the command cannot
    # have exited while this byte is withheld. The timeout did not free it.
    %{jobs: jobs} = :sys.get_state(SubCore.Host.NativeCommand.Owner)

    assert %{worker: ^worker, acquired: %{port: ^native_port}, retired: false, down: false} =
             jobs[ticket]

    assert Process.alive?(worker)
    assert :ok = :gen_tcp.send(control, "e")
    assert {:ok, "eof"} = :gen_tcp.recv(control, 3, 5_000)
    # The child has closed its writers. ERTS may defer Port EOF until exit.
    refute_received {:native_command_ownership, ^ticket, :retired, _}
    %{jobs: jobs} = :sys.get_state(SubCore.Host.NativeCommand.Owner)
    assert %{retired: false, down: false} = jobs[ticket]

    assert :ok = :gen_tcp.send(control, "x")

    assert_receive {:native_command_ownership, ^ticket, :retired,
                    %{
                      native: %{eof: true, exit_status: 0, port: ^native_port},
                      worker_down: {:normal, ^worker}
                    }},
                   5_000

    %{jobs: jobs} = :sys.get_state(SubCore.Host.NativeCommand.Owner)
    refute Map.has_key?(jobs, ticket)
    refute Process.alive?(worker)
    # The timed-out caller's reply alias is closed; no late success is published
    # to a reused caller mailbox or used to discharge a different operation.
  end
end
