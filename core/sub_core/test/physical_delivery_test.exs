defmodule SubCore.PhysicalDeliveryTest do
  use ExUnit.Case, async: true

  alias SubCore.{Delivery, Parameters}
  alias SubCore.Wire.Frame

  @last 18_446_744_073_709_551_615
  @ctx :binary.copy(<<1>>, 48)

  test "admission and credit frames agree at the final representable interval" do
    for size <- [1, 65_536, 131_072], offset <- [@last - size, @last - size + 1] do
      accepted = offset + size <= @last
      assert match?({:ok, _}, Parameters.operation({:read, :stdout, offset, size})) == accepted

      assert match?(
               {:ok, _},
               Frame.encode(:credit, 1, 1, <<1, offset::64, size::32>>, @ctx, subject(:credit))
             ) ==
               accepted
    end
  end

  test "a write that would overflow cannot acquire a slot" do
    for size <- [1, 65_536], offset <- [@last - size, @last - size + 1] do
      data = :binary.copy(<<1>>, size)
      accepted = offset + size <= @last

      assert match?({:ok, _}, Parameters.operation({:write, data, expected_offset: offset})) ==
               accepted

      assert match?(
               {:ok, _},
               Frame.encode(
                 :write,
                 1,
                 1,
                 <<0::128, offset::64, data::binary>>,
                 @ctx,
                 subject(:write)
               )
             ) == accepted
    end
  end

  test "a terminal read retains the guardian's loss reason without moving the cursor" do
    for {status, reason, expected} <- [
          {"eof", nil, nil},
          {"truncated", "read_failure", :read_failure},
          {"truncated", "drain_timeout", :drain_timeout}
        ] do
      end_frame = %{
        kind: :stream_end,
        payload: %{
          "channel" => "stdout",
          "next_offset" => "7",
          "status" => status,
          "reason" => reason
        }
      }

      assert {:ok, %{eof?: true, truncation: ^expected, next_cursor: 7, gap: nil}} =
               Delivery.parse(:stdout, 7, 1, [end_frame])

      for invalid <- [
            %{"status" => "eof", "reason" => "read_failure"},
            %{"status" => "truncated", "reason" => nil},
            %{"next_offset" => "8"}
          ] do
        bad = %{end_frame | payload: Map.merge(end_frame.payload, invalid)}
        assert {:error, %{code: :protocol_mismatch}} = Delivery.parse(:stdout, 7, 1, [bad])
      end
    end
  end

  defp subject(kind) do
    handle = %{
      namespace: :binary.copy(<<1>>, 16),
      id: :binary.copy(<<2>>, 16),
      incarnation: :binary.copy(<<3>>, 16)
    }

    if kind in [:write, :close_stdin, :credit, :output, :ack, :gap, :stream_end],
      do: Frame.subject(handle, :data, 1),
      else: Frame.subject(handle)
  end
end
