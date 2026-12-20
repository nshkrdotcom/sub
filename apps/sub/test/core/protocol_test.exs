defmodule Sub.ProtocolTest do
  use ExUnit.Case, async: true
  use ExUnitProperties
  alias Sub.Wire.Frame
  alias Sub.Wire.Codec

  test "SP1 vectors agree across native and BEAM decoders" do
    path = Path.expand("../../../../native/tests/contracts/sp1.json", __DIR__)
    cases = JSON.decode!(File.read!(path))
    assert %{"schema" => 1, "generation" => 1, "record" => 1, "header_bytes" => 24} = cases

    for c <- cases["frames"] do
      packet = Base.decode16!(c["hex"], case: :lower) <> :binary.copy(<<0>>, c["zero_bytes"])
      assert match?({:ok, _}, Frame.decode(packet)) == c["accept"], c["id"]
    end

    for c <- cases["starts"] do
      digest = Base.encode16(:crypto.hash(:sha256, c["raw"]), case: :lower)
      assert digest == c["digest"] == c["accept"], c["id"]
    end

    for c <- cases["receipts"] do
      r = %{
        "op_id" => String.duplicate("0", 32),
        "input_offset" => "0",
        "accepted_bytes" => 2,
        "written_bytes" => c["written"],
        "state" => c["state"],
        "completion_unconfirmed" => c["uncertain"]
      }

      assert match?({:ok, _}, Sub.Contract.WriteReceipt.decode(r, <<0::128>>)) == c["accept"],
             c["id"]
    end
  end

  property "binary write frames roundtrip without text conversion" do
    check all(
            payload <- binary(min_length: 1, max_length: 4096),
            offset <- integer(0..(18_446_744_073_709_551_615 - byte_size(payload))//1),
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

  test "raw frames reject invalid channels, credits and cursor overflow" do
    max = 18_446_744_073_709_551_615
    last = max - 1

    for {kind, code, payload, valid} <- [
          {:write, 0x11, <<0::128, max::64, 0>>, false},
          {:write, 0x11, <<0::128, last::64, 0>>, true},
          {:output, 0x21, <<4, last::64, 0>>, false},
          {:output, 0x21, <<2, max::64, 0>>, false},
          {:output, 0x21, <<2, last::64, 0>>, true},
          {:credit, 0x20, <<0, last::64, 1::32>>, false},
          {:credit, 0x20, <<1, 0::64, 131_073::32>>, false},
          {:credit, 0x20, <<1, 0::64, 0::32>>, false},
          {:credit, 0x20, <<1, max::64, 1::32>>, false},
          {:credit, 0x20, <<1, last::64, 1::32>>, true},
          {:ack, 0x22, <<0, max::64>>, false},
          {:ack, 0x22, <<3, max::64>>, false}
        ] do
      request = if kind == :output, do: 0, else: 1
      wire = <<1, code, 0::16, request::64, 9::64, 0::32, payload::binary>>

      if valid do
        assert {:ok, ^wire} = Frame.encode(kind, request, 9, payload)
        assert {:ok, %{kind: ^kind, payload: ^payload}} = Frame.decode(wire)
      else
        assert {:error, :invalid_frame} = Frame.encode(kind, request, 9, payload)
        assert {:error, :invalid_frame} = Frame.decode(wire)
      end
    end
  end

  test "raw wire encoding matches the native protocol vectors" do
    for {kind, request, payload, expected} <- [
          {:credit, 7, <<2, 42::64, 65_536::32>>,
           "01200000000000000000000700000000000000090000000002000000000000002a00010000"},
          {:output, 0, <<2, 42::64, 0, 255>>,
           "01210000000000000000000000000000000000090000000002000000000000002a00ff"},
          {:ack, 7, <<2, 44::64>>,
           "01220000000000000000000700000000000000090000000002000000000000002c"}
        ] do
      assert {:ok, wire} = Frame.encode(kind, request, 9, payload)
      assert Base.encode16(wire, case: :lower) == expected
      assert {:ok, %{kind: ^kind, request: ^request, payload: ^payload}} = Frame.decode(wire)
    end
  end
end
