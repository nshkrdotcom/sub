defmodule SubNifTest do
  use ExUnit.Case, async: true
  test "companion installation never enables the unavailable transport" do
    assert {:error, :deferred} = SubNif.availability()
    assert {:error, %Sub.Contract.Error{code: :nif_unavailable}} = Sub.capabilities(transport: :nif)
  end
end
