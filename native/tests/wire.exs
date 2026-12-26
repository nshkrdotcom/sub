# Exercise the real Sub codec, without Mix dependencies or the old helper.
root = Path.expand("../..", __DIR__)

for name <- ["contract/channel", "wire/codec", "wire/frame"] do
  Code.require_file(Path.join(root, "core/sub_core/lib/sub_core/#{name}.ex"))
end

defmodule NativeWireTest do
  alias SubCore.Wire.Frame
  @windows match?({:win32, _}, :os.type())

  def run(exe) do
    version(exe)
    fragmented(exe)

    hello = %{
      namespace_id: String.duplicate("01", 16),
      session_id: String.duplicate("02", 16),
      incarnation: String.duplicate("03", 16),
      vm_identity: String.duplicate("04", 32),
      minor: 0
    }

    spec = %{
      executable: Path.expand("never-launch.exe"),
      args: ["argument"],
      cwd: File.cwd!(),
      env: for(n <- 1..300, do: ["K#{n}", "v"]),
      containment: if(@windows, do: "strong", else: "root"),
      stdin: "pipe",
      stdout: "capture",
      stderr: "capture",
      deadline_ms: nil,
      idle_timeout_ms: nil,
      drain_timeout_ms: 100,
      required_capabilities: [],
      overflow: "block",
      output_bytes: 1,
      retention_ms: 1,
      cancel_plan: [["kill", 0]]
    }

    start = %{
      op_id: String.duplicate("06", 16),
      spec_digest: String.duplicate("07", 32),
      spec: spec
    }

    # Exact QC56 golden vectors, without the outer OTP length prefix.
    golden = [
      {:ping, 1, 9, %{},
       "0230000100000000000000010000000000000009000000000101010101010101010101010101010101010101010101010101010101010101010101010101010101010101010101017b7d"},
      {:credit, 7, 9, <<2, 42::64, 65_536::32>>,
       "02200001000000000000000700000000000000090000000001010101010101010101010101010101010101010101010101010101010101010101010101010101010101010101010102000000000000002a00010000"},
      {:output, 7, 9, <<2, 42::64, 0, 255>>,
       "02210001000000000000000700000000000000090000000001010101010101010101010101010101010101010101010101010101010101010101010101010101010101010101010102000000000000002a00ff"},
      {:ack, 7, 9, <<2, 44::64>>,
       "02220001000000000000000700000000000000090000000001010101010101010101010101010101010101010101010101010101010101010101010101010101010101010101010102000000000000002c"}
    ]

    packets =
      for {kind, request, epoch, value, hex} <- golden do
        {:ok, packet} = Frame.encode(kind, request, epoch, value, :binary.copy(<<1>>, 48))
        ^hex = Base.encode16(packet, case: :lower)
        packet
      end

    packets =
      packets ++
        [
          encode(:hello, 1, 0, hello),
          encode(:start, 2, 1, start),
          encode(:write, 3, 1, <<0::128, 0::64, :binary.copy(<<255>>, 65_536)::binary>>),
          encode(:output, 7, 1, <<1, 0::64, :binary.copy(<<0>>, 65_536)::binary>>),
          encode(:event, 0, 1, %{event_seq: 2}),
          encode(:gap, 7, 1, %{}),
          encode(:ping, 4, 1, String.duplicate("z", 245_758))
        ]

    responses = exchange(exe, packets)
    ^packets = responses
    for packet <- responses, do: {:ok, _} = Frame.decode(packet)

    bad_hello =
      for h <- [
            Map.put(hello, :minor, 1),
            Map.delete(hello, :minor),
            Map.put(hello, :takeover, false),
            Map.put(hello, :client_nonce, String.duplicate("05", 32)),
            Map.put(hello, :extra, 1)
          ],
          do: encode(:hello, 1, 0, h)

    bad_start =
      for s <- [
            %{spec | env: %{k: "v"}},
            %{spec | env: [["K", "a"], ["K", "b"]]},
            Map.put(spec, :metadata, %{x: "deferred"}),
            %{spec | output_bytes: 0}
          ],
          do: encode(:start, 10, 1, %{start | spec: s})

    expected_errors =
      List.duplicate({1, 0, "protocol_mismatch"}, length(bad_hello)) ++
        List.duplicate({10, 1, "invalid_spec"}, length(bad_start))

    for {response, {request, expected_epoch, expected_code}} <-
          Enum.zip(exchange(exe, bad_hello ++ bad_start), expected_errors) do
      {:ok,
       %{
         kind: :reply,
         request: req,
         epoch: epoch,
         payload: %{"status" => "error", "error" => %{"code" => code, "retry" => "never"}}
       }} = Frame.decode(response)

      {^request, ^expected_epoch, ^expected_code} = {req, epoch, code}
    end

    reject_bad_frames(exe)

    IO.puts("native frame golden, codec, HELLO/START validation, receipt and framed EOF passed")
  end

  defp reject_bad_frames(exe) do
    bad_frames = [
      <<>>,
      <<2, 48, 0::176, "{}">>,
      raw_json(~s({"x":1,"x":2})),
      raw_json("1.0"),
      raw_json(String.duplicate("[", 17) <> "0" <> String.duplicate("]", 17)),
      <<2, 32, 1::16, 1::64, 1::64, 0::32, :binary.copy(<<1>>, 48)::binary, 1, 0::64, 0::32>>,
      <<2, 33, 1::16, 0::64, 1::64, 0::32, :binary.copy(<<1>>, 48)::binary, 1,
        18_446_744_073_709_551_615::64, 1>>
    ]

    for bad <- bad_frames do
      {:error, :invalid_frame} = Frame.decode(bad)
      port = open(exe, ["wire-check", "1"], [:exit_status, {:packet, 4} | async_options()])

      try do
        true = Port.command(port, bad)
        {:exit_status, 1} = event(port)
      after
        close(port)
      end
    end
  end

  defp fragmented(exe) do
    packet = encode(:ping, 1, 9, %{})
    framed = <<byte_size(packet)::32, packet::binary>>
    termination = if @windows, do: :eof, else: :exit_status
    port = open(exe, ["wire-check", "1"], [termination | async_options()])

    try do
      <<prefix::binary-size(2), rest::binary>> = framed
      true = Port.command(port, prefix)

      # The native stream unit test separately proves partial input remains
      # pending. This real port verifies split delivery and exact framing.
      true = Port.command(port, rest)
      ^framed = read_exact(port, <<>>, byte_size(framed))
      expected = if @windows, do: :eof, else: {:exit_status, 0}
      ^expected = event(port)
    after
      close(port)
    end

    port = open(exe, ["wire-check", "1"], [:exit_status | async_options()])

    try do
      true = Port.command(port, <<262_145::32>>)
      {:exit_status, 1} = event(port)
    after
      close(port)
    end
  end

  defp read_exact(port, acc, size) when byte_size(acc) < size do
    {:data, data} = event(port)
    read_exact(port, acc <> data, size)
  end

  defp read_exact(_port, acc, size) when byte_size(acc) == size, do: acc

  defp version(exe) do
    port = open(exe, ["version", "--await-receipt"], [:exit_status])

    try do
      line = read_line(port, <<>>)
      true = String.starts_with?(line, "subd ") and String.ends_with?(line, " protocol 2.0\n")

      # The successful and invalid receipts below establish exit status from
      # the actual receipt, not from a short observation interval.
      true = Port.command(port, <<1>>)
      {:exit_status, 0} = event(port)
    after
      close(port)
    end

    port = open(exe, ["version", "--await-receipt"], [:exit_status])

    try do
      _ = read_line(port, <<>>)
      true = Port.command(port, <<2>>)
      {:exit_status, 1} = event(port)
    after
      close(port)
    end
  end

  defp read_line(port, acc) do
    {:data, bytes} = event(port)
    data = acc <> bytes
    true = byte_size(data) <= 256

    if String.ends_with?(data, "\n"),
      do: String.replace(data, "\r\n", "\n"),
      else: read_line(port, data)
  end

  defp raw_json(payload),
    do: <<2, 48, 1::16, 1::64, 9::64, 0::32, :binary.copy(<<1>>, 48)::binary, payload::binary>>

  defp encode(k, r, e, p) do
    {:ok, packet} = Frame.encode(k, r, e, p, :binary.copy(<<1>>, 48))
    packet
  end

  defp exchange(exe, packets) do
    termination = if @windows, do: :eof, else: :exit_status

    port =
      open(exe, ["wire-check", Integer.to_string(length(packets))], [
        termination,
        {:packet, 4} | async_options()
      ])

    try do
      # Submit and receive one at a time: the last reply must precede EOF.
      replies =
        for packet <- packets do
          true = Port.command(port, packet)
          {:data, response} = event(port)
          response
        end

      expected = if @windows, do: :eof, else: {:exit_status, 0}
      ^expected = event(port)
      replies
    after
      close(port)
    end
  end

  defp open(exe, args, opts),
    do:
      Port.open({:spawn_executable, exe}, [
        :binary,
        :hide,
        :use_stdio,
        {:args, Enum.map(args, &String.to_charlist/1)} | opts
      ])

  defp async_options, do: if(@windows, do: [:overlapped_io], else: [])

  defp close(port) do
    if Port.info(port), do: Port.close(port)
  rescue
    ArgumentError -> :ok
  end

  defp event(port) do
    receive do
      {^port, message} -> message
    after
      15_000 -> raise "wire helper stalled"
    end
  end
end

[exe] = System.argv()
NativeWireTest.run(exe |> Path.expand() |> String.to_charlist())
