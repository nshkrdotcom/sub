defmodule SubCore.JsonBudgetTest do
  use ExUnit.Case, async: true
  alias SubCore.Wire.Codec

  test "one cumulative node budget spans independent sibling arrays" do
    # Root + four array containers + their leaves is exactly 16,384 nodes.
    admitted = [
      List.duplicate(0, 4096),
      List.duplicate(0, 4096),
      List.duplicate(0, 4096),
      List.duplicate(0, 4091)
    ]

    assert {:ok, bytes} = Codec.encode(admitted)
    assert {:ok, ^admitted} = Codec.decode(bytes)
    refused = List.update_at(admitted, 3, &[0 | &1])
    assert {:error, :invalid_json} = Codec.encode(refused)
    assert {:error, :invalid_json} = Codec.decode(JSON.encode!(refused))
  end

  test "escaping and cumulative values are charged before allocation" do
    # Six output bytes per NUL, plus two quotes.
    assert {:ok, _} = Codec.encode(:binary.copy(<<0>>, 40_959))
    assert {:error, :invalid_json} = Codec.encode(:binary.copy(<<0>>, 40_960))
    assert {:ok, _} = Codec.encode(String.duplicate("x", 245_758))
    assert {:error, :invalid_json} = Codec.encode(String.duplicate("x", 245_759))
    assert {:error, :invalid_json} = Codec.encode(%{:same => 1, "same" => 2})
  end

  test "both encode and parse reject floating and oversized integer domains" do
    for value <- [1.0, -9_223_372_036_854_775_809, 18_446_744_073_709_551_616] do
      assert {:error, :invalid_json} = Codec.encode(value)
      assert {:error, :invalid_json} = Codec.decode(JSON.encode!(value))
    end

    for value <- [-9_223_372_036_854_775_808, 18_446_744_073_709_551_615] do
      assert {:ok, bytes} = Codec.encode(value)
      assert {:ok, ^value} = Codec.decode(bytes)
    end
  end
end
