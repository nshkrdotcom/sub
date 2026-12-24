defmodule SubInd.TransportDeadlineTest do
  use ExUnit.Case, async: false
  alias SubCore.Contract.Error
  alias SubInd.Transport.{Agent, Management}

  test "expired remote admission remains timeout before SSL/configuration checks" do
    at = System.monotonic_time(:millisecond) - 1
    op = <<9::128>>
    client = %{host: "not-connected", route: %{}}

    assert {:error,
            %Error{
              code: :timeout,
              stage: :agent,
              retry: :safe,
              operation_id: ^op,
              detail: %{effect: :not_applied}
            }} =
             Agent.call(client, {:capabilities, <<1::128>>}, [operation_id: op], at)

    assert {:error, %Error{code: :timeout, retry: :safe}} =
             Management.manage("local", <<1::128>>, :admission, at)

    session = <<8::128>>

    assert {:error, %Error{code: :timeout, retry: :safe, session_id: ^session, operation_id: ^op}} =
             Management.manage(
               "local",
               <<1::128>>,
               {:reclaim, session, <<2::128>>, op, "original cleanup"},
               at
             )
  end

  test "options and connect expiry preserve typed safe errors without opening a peer" do
    assert {:ok, _} = Application.ensure_all_started(:ssl)
    key = {Agent, :clock, self()}
    at = System.monotonic_time(:millisecond) + 5000

    client = %{
      host: "localhost",
      route: %{
        address: "127.0.0.1",
        port: 1,
        certfile: "/absent/client",
        keyfile: "/absent/key",
        cacertfile: "/absent/ca"
      }
    }

    try do
      for boundary <- [:watchdog, :tls_options, :connect] do
        :persistent_term.put(key, fn stage ->
          if stage == boundary, do: at, else: System.monotonic_time(:millisecond)
        end)

        assert {:error,
                %Error{
                  code: :timeout,
                  stage: :agent,
                  retry: :safe,
                  detail: %{boundary: ^boundary, effect: :not_applied}
                }} =
                 Agent.call(client, {:capabilities, <<1::128>>}, [], at)
      end
    after
      :persistent_term.erase(key)
    end
  end

  test "terminal inspection has no invented live attachment and rejects unsettled records" do
    id = <<1::128>>
    sid = Base.encode16(id, case: :lower)

    row = %{
      "session" => sid,
      "incarnation" => String.duplicate("02", 16),
      "scope" => "root",
      "phase" => "settled",
      "locked" => false,
      "bytes" => 0
    }

    value = %{
      "host_id" => "local",
      "namespace_id" => String.duplicate("03", 16),
      "generation" => String.duplicate("02", 16),
      "session_id" => sid,
      "record" => row,
      "anchor" => nil,
      "attachment_epoch" => nil,
      "attach_id" => nil
    }

    for phase <- ["settled", "never_started"] do
      accepted = put_in(value["record"]["phase"], phase)
      assert {:ok, ^accepted} = Management.validate({:inspect, id}, accepted)
    end

    for bad <- [
          put_in(value["record"]["phase"], "prepared"),
          put_in(value["record"]["locked"], true),
          put_in(value["record"]["session"], String.duplicate("04", 16)),
          Map.put(value, "attachment_epoch", "1"),
          Map.put(value, "attachment_id", nil)
        ] do
      assert {:error, _} = Management.validate({:inspect, id}, bad)
    end
  end
end
