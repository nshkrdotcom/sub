defmodule Sub.LookupIdentityTest do
  use ExUnit.Case, async: true
  alias Sub.Contract.Handle
  alias Sub.Runtime.Namespace
  alias SubCore.Contract.Error

  @registry Sub.Runtime.Registry
  test "key and full direct handle shape must agree" do
    ns = Namespace.id()
    id = fresh()
    h = handle(ns, id)
    private = handle(fresh(), id)
    register(private, {private, make_ref(), :private_anchor})

    for value <- [
          {h, make_ref(), :private_anchor},
          {private, make_ref()},
          {%{h | id: fresh()}, make_ref()},
          {%{h | incarnation: nil}, make_ref()}
        ] do
      register(h, value)
      assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
      Registry.unregister(@registry, Handle.key(h))
    end

    register(h, {h, make_ref()})
    assert {:ok, ^h} = Sub.lookup(id)
    wrong = %{h | incarnation: fresh()}

    assert {:error, %Error{code: :outcome_unknown, detail: %{reason: :incarnation_mismatch}}} =
             Sub.status(wrong)

    Registry.unregister(@registry, Handle.key(h))
    assert {:error, %Error{code: :not_found}} = Sub.lookup(id)
  end

  @tag :slow
  test "namespace restart invalidates bare IDs from the old direct generation" do
    SubTest.Peer.run(Sub.IsolatedNamespace, :restart, [])
  end

  defp fresh, do: :crypto.strong_rand_bytes(16)
  defp handle(ns, id), do: %Handle{namespace: ns, id: id, incarnation: fresh()}

  defp register(h, value) do
    assert {:ok, _} = Registry.register(@registry, Sub.Contract.Handle.key(h), value)
  end
end
