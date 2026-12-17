defmodule Sub.ProtocolTest do
  use ExUnit.Case, async: true
  use ExUnitProperties
  alias Sub.Wire.Frame
  alias Sub.Wire.Codec

  property "binary write frames roundtrip without text conversion" do
    check all(
            payload <- binary(min_length: 1, max_length: 4096),
            offset <- integer(0..18_446_744_073_709_551_615),
            epoch <- positive_integer()
          ) do
      id = <<0::128>>
      p = <<id::binary, offset::64, payload::binary>>
      assert {:ok, wire} = Frame.encode(:write, 1, epoch, p)
      assert {:ok, %{kind: :write, epoch: ^epoch, request: 1, payload: ^p}} = Frame.decode(wire)
    end
  end

  test "malformed header, unknown kind, reserved bits and duplicates are rejected" do
    assert {:error, _} = Frame.decode(<<1, 0, 0::176>>)
    assert {:error, _} = Frame.decode(<<1, 0x32, 1::16, 1::64, 1::64, 0::32, "{}">>)
    assert {:error, _} = Codec.decode(~s({"op_id":"first","op_id":"second"}))

    assert {:error, _} =
             Codec.decode(String.duplicate("[", 17) <> "0" <> String.duplicate("]", 17))
  end
end
