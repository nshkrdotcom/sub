defmodule SubCore.ProtocolTest do
  use ExUnit.Case, async: true
  use ExUnitProperties
  alias SubCore.Calls
  alias SubCore.Contract.{WriteReceipt, WriteStatus}
  alias SubCore.Wire.{Codec, Frame}

  test "custody evidence is specific to its subject, actual scope and fresh revision" do
    handle = %{id: <<1::128>>, namespace: <<2::128>>, incarnation: <<3::128>>}

    status = %{
      phase: :finalized,
      containment_actual: :strong,
      attachment_epoch: 2,
      event_seq: 5,
      freshness: :authoritative,
      lease: :active,
      cleanup: {:confirmed, :strong}
    }

    project = &SubCore.Observation.custody/2
    assert %{cleanup: :confirmed, scope: :strong, proof_id: proof} = project.(handle, status)
    assert is_binary(proof)
    assert project.(handle, status).proof_id == proof

    for other <- [
          %{handle | namespace: <<4::128>>},
          %{handle | incarnation: <<4::128>>},
          Map.put(handle, :host, "other")
        ] do
      refute project.(other, status).proof_id == proof
    end

    for other <- [%{status | attachment_epoch: 3}, %{status | event_seq: 6}] do
      refute project.(handle, other).proof_id == proof
    end

    for other <- [
          %{status | freshness: :stale},
          %{status | cleanup: {:confirmed, :group}},
          %{status | phase: :finalizing}
        ] do
      assert %{cleanup: :unresolved, proof_id: nil} = project.(handle, other)
    end
  end

  test "native frame vectors agree across native and BEAM decoders" do
    path = Path.expand("../../../native/tests/contracts/frames.json", __DIR__)
    cases = JSON.decode!(File.read!(path))
    assert %{"schema" => 2, "generation" => 1, "record" => 1, "header_bytes" => 128} = cases

    for {kind, request, payload} <- [
          {:ping, 1, %{}},
          {:credit, 7, <<2, 42::64, 65_536::32>>},
          {:output, 7, <<2, 42::64, 0, 255>>},
          {:ack, 7, <<2, 44::64>>}
        ] do
      expected = Map.fetch!(cases["golden"], Atom.to_string(kind))

      assert {:ok, wire} =
               Frame.encode(kind, request, 9, payload, :binary.copy(<<1>>, 48), subject(kind))

      assert Base.encode16(wire, case: :lower) == expected
      assert {:ok, %{kind: ^kind, request: ^request, payload: ^payload}} = Frame.decode(wire)
    end

    contract = cases["transactions"]

    for {name, id} <- contract["kinds"] do
      kind = String.to_existing_atom(name)
      request = if kind == :event, do: 0, else: 1

      payload =
        case kind do
          :credit -> <<1, 0::64, 1::32>>
          :ack -> <<1, 0::64>>
          :write -> <<0::192, 1>>
          :output -> <<1, 0::64, 1>>
          _ -> %{}
        end

      assert {:ok, <<3, ^id, _::binary>>} =
               Frame.encode(kind, request, 1, payload, :binary.copy(<<1>>, 48), subject(kind))

      assert match?(
               {:ok, _},
               Frame.encode(kind, 1 - request, 1, payload, :binary.copy(<<1>>, 48), subject(kind))
             ) == (kind == :challenge)
    end

    conn = %{epoch: 7, request: 9, context: :binary.copy(<<1>>, 48), subject: subject(:ping)}

    for {name, success} <- contract["session"]["success"],
        reply <- ~w(output gap stream_end reply snapshot_reply pong attached data_offer) do
      kind = String.to_existing_atom(name)

      frame = %{
        subject: conn.subject,
        context: conn.context,
        request: 9,
        epoch: 7,
        kind: String.to_existing_atom(reply),
        payload: %{"status" => "ok", "result" => %{}}
      }

      assert match?({:ok, _, _, _}, SubCore.Wire.response(conn, kind, frame)) == reply in success
      assert {:error, _, _} = SubCore.Wire.response(conn, kind, %{frame | epoch: 6})
      assert {:error, _, _} = SubCore.Wire.response(conn, kind, %{frame | request: 8})
    end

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

      assert match?({:ok, _}, WriteReceipt.decode(r, <<0::128>>)) == c["accept"],
             c["id"]
    end
  end

  test "busy reads wake on their own bytes, gaps or EOF on either side of parking" do
    read = %{id: 1, op: {:read, :stderr, 300_000, 65_536}, observed_event: 1, deadline: 100}
    write = %{id: 2, op: {:await_write, <<1::128>>}, deadline: 90}

    snapshot = fn tail, closed ->
      %{
        freshness: :authoritative,
        streams: %{
          "stderr" => %{"next" => tail, "closed" => closed},
          "stdout" => %{"next" => "65536", "closed" => false}
        }
      }
    end

    s = %{
      active: read,
      last_event: 2,
      snapshot: snapshot.("300000", false),
      waiting: %{2 => write},
      queue: []
    }

    assert {parked, []} = Calls.park_call(s)
    assert %{waiting: %{1 => ^read}, queue: [^write]} = Calls.resume_waiters(parked)

    for next <- [snapshot.("300001", false), snapshot.("300000", true)] do
      assert {%{queue: [^read]}, []} = Calls.park_call(%{s | snapshot: next})

      assert %{waiting: waiting, queue: [^write, ^read]} =
               Calls.resume_waiters(%{parked | snapshot: next})

      assert waiting == %{}
    end
  end

  test "write and status replies share progress but only a pending wait parks" do
    op = <<1::128>>
    s = %{latest_write: nil}

    raw = %{
      "op_id" => Base.encode16(op, case: :lower),
      "input_offset" => "2",
      "accepted_bytes" => 2,
      "written_bytes" => 1,
      "state" => "accepted",
      "completion_unconfirmed" => false
    }

    assert {:error, ^op} = Calls.observe_write(s, {:write_result, op, 0, 2}, raw)
    assert {:error, ^op} = Calls.observe_write(s, {:write_result, op, 2, 1}, raw)

    assert {:ok, pending, %WriteReceipt{state: :accepted}} =
             Calls.observe_write(s, {:write_result, op, 2, 2}, raw)

    wait = {:write_status, op, :wait}
    assert {:park, ^pending} = Calls.observe_write(s, wait, raw)

    assert {:ok, ^pending, %WriteStatus{state: :accepted}} =
             Calls.observe_write(s, {:write_status, op, :once}, raw)

    assert {:error, ^op} = Calls.observe_write(pending, wait, %{raw | "written_bytes" => 0})

    old = %{
      raw
      | "op_id" => String.duplicate("0", 32),
        "input_offset" => "0",
        "state" => "written",
        "written_bytes" => 2
    }

    assert {:ok, ^pending, %WriteStatus{input_offset: 0}} =
             Calls.observe_write(pending, {:write_status, <<0::128>>, :wait}, old)

    for state <- [:partial, :unknown] do
      final = %{
        raw
        | "state" => Atom.to_string(state),
          "completion_unconfirmed" => state == :unknown
      }

      assert {:ok, closed, %WriteStatus{state: ^state, written_bytes: 1}} =
               Calls.observe_write(pending, wait, final)

      assert {:error, ^op} = Calls.observe_write(closed, wait, raw)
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

      assert {:ok, wire} =
               Frame.encode(:write, 1, epoch, p, :binary.copy(<<1>>, 48), subject(:write))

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
          {:credit, 0x20, <<1, 0::64, 131_072::32>>, true},
          {:credit, 0x20, <<1, 0::64, 131_073::32>>, false},
          {:credit, 0x20, <<1, 0::64, 0::32>>, false},
          {:credit, 0x20, <<1, max::64, 1::32>>, false},
          {:credit, 0x20, <<1, last::64, 1::32>>, true},
          {:ack, 0x22, <<0, max::64>>, false},
          {:ack, 0x22, <<3, max::64>>, false}
        ] do
      request = 1

      wire =
        <<3, code, 1, 0, request::64, 9::64, 1::64, :binary.copy(<<1>>, 16)::binary,
          :binary.copy(<<2>>, 16)::binary, :binary.copy(<<3>>, 16)::binary, 0::32,
          :binary.copy(<<1>>, 48)::binary, payload::binary>>

      if valid do
        assert {:ok, ^wire} =
                 Frame.encode(kind, request, 9, payload, :binary.copy(<<1>>, 48), subject(kind))

        assert {:ok, %{kind: ^kind, payload: ^payload}} = Frame.decode(wire)
      else
        assert {:error, :invalid_frame} =
                 Frame.encode(kind, request, 9, payload, :binary.copy(<<1>>, 48), subject(kind))

        assert {:error, :invalid_frame} = Frame.decode(wire)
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
