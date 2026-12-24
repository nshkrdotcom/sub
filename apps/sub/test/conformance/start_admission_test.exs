defmodule Sub.StartAdmissionTest do
  use ExUnit.Case, async: true

  alias SubCore.Contract.{Error}
  alias Sub.Contract.{Handle}
  alias Sub.Runtime.{Namespace, Session}

  test "a refused admission releases its registry key before the actor exits" do
    handle = %Handle{
      namespace: Namespace.id(),
      id: :crypto.strong_rand_bytes(16),
      incarnation: :crypto.strong_rand_bytes(16)
    }

    key = {handle.namespace, handle.id}
    capacity = :sys.get_state(Sub.Runtime.Ledger).capacity

    config = %{
      handle: handle,
      lifetime: :terminate_on_vm_exit,
      spec: %{native: %{output_bytes: capacity.bytes + 1, containment: :root}},
      start_deadline: System.monotonic_time(:millisecond) + 5000
    }

    # Keep the registering process alive so exit cleanup cannot mask a leak.
    assert :checked =
             Namespace.with_start(fn ticket ->
               :ok = Namespace.put_start(ticket, config)
               assert {:stop, %Error{code: :quota_exceeded}} = Session.init(ticket)
               assert Registry.lookup(Sub.Runtime.Registry, key) == []
               :checked
             end)
  end

  @tag :tmp_dir
  @tag :slow
  test "startup saturation and caller death do not queue configs or launch stale tickets", %{
    tmp_dir: dir
  } do
    Sub.Isolated.run(Sub.IsolatedAdmission, :saturation, [Sub.TestFixture.path(), dir])
  end

  @tag :tmp_dir
  @tag :slow
  test "expired queued START never acquires a root", %{tmp_dir: dir} do
    Sub.Isolated.run(Sub.IsolatedAdmission, :expiry, [Sub.TestFixture.path(), dir])
  end
end
