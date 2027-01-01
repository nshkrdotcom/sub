defmodule SubCore.CorrelationTest do
  use ExUnit.Case, async: true
  alias SubCore.Wire
  alias SubCore.Wire.Correlation

  defp entry(request, kind) do
    {make_ref(), kind,
     %{
       request: request,
       epoch: 7,
       context: :binary.copy(<<1>>, 48),
       subject: %{
         role: :control,
         generation: 0,
         namespace: <<1::128>>,
         id: <<2::128>>,
         incarnation: <<3::128>>
       }
     }, make_ref()}
  end

  defp reply({_, _, sent, _}, result) do
    Map.merge(sent, %{kind: :reply, payload: %{"status" => "ok", "result" => result}})
  end

  test "protected stop receipt cannot settle a pending original START" do
    start = entry(1, :start)
    stop = entry(2, :cancel)
    progress = entry(3, :ping)
    pending = [start, stop, progress]

    assert {:ok, ^stop, [^start, ^progress]} = Correlation.take(pending, reply(stop, %{}))
    assert {:ok, %{}, _, _} = Wire.response(elem(stop, 2), :cancel, reply(stop, %{}))

    assert {:error, %{code: :protocol_mismatch}, _} =
             Wire.response(elem(start, 2), :start, reply(stop, %{}))

    # Receipt ownership includes the unchanged timer token. No completion of
    # another class resets the original acquisition's absolute watchdog.
    remaining = [start, progress]
    assert {:ok, ^start, [^progress]} = Correlation.take(remaining, reply(start, %{}))
  end

  test "each admission class has one fixed slot and unknown receipts consume none" do
    start = entry(1, :start)
    stop = entry(2, :kill)
    progress = entry(3, :ping)
    assert Correlation.available?([], :start)
    refute Correlation.available?([start], :snapshot)
    assert Correlation.available?([start], :kill)
    refute Correlation.available?([start, stop], :cancel)
    assert Correlation.available?([start, stop], :ping)
    refute Correlation.available?([start, stop, progress], :unbind_data)
    assert :error = Correlation.take([start, stop, progress], %{request: 4})
    assert :error = Correlation.take([start, start], %{request: 1})
  end

  test "matching request number still requires original context and epoch" do
    start = entry(9, :start)
    frame = reply(start, %{})
    assert {:ok, ^start, []} = Correlation.take([start], frame)

    assert {:error, %{code: :protocol_mismatch}, _} =
             Wire.response(elem(start, 2), :start, %{frame | context: <<0::256>>})

    assert {:error, %{code: :protocol_mismatch}, _} =
             Wire.response(elem(start, 2), :start, %{frame | epoch: 8})
  end
end
