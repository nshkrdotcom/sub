defmodule Sub.Test.Fixture do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [Sub, ExUnit, Sub.NativeCommand],
    exports: []

  import ExUnit.Assertions
  alias Sub.Contract.{Error, ReadResult}

  def path do
    suffix = if match?({:win32, _}, :os.type()), do: ".exe", else: ""
    Path.join([List.to_string(:code.priv_dir(:sub)), "test-fixtures", "sub-fixture" <> suffix])
  end

  def verify! do
    unless File.regular?(path()),
      do: raise("native test fixture missing; run ordinary mix test with source compilation")

    assert {:ok, raw} = command(["version"])
    assert String.trim(raw) == "sub-fixture 0.1.0"
  end

  def command(args), do: Sub.NativeCommand.run(path(), args, 10_000, max_bytes: 1_048_576)

  def session(args, opts \\ []) do
    {:ok, h} = Sub.spawn(path(), args, Keyword.put_new(opts, :owner, nil))
    ExUnit.Callbacks.on_exit(fn -> cleanup(h, opts) end)
    h
  end

  def cleanup(h, opts \\ []) do
    case Sub.attach(h, Keyword.take(opts, [:state_dir]) ++ [owner: nil, takeover: true]) do
      {:ok, %{final: nil}} ->
        Sub.kill(h)
        Sub.wait(h, timeout: 10_000)
        Sub.forget(h)

      {:ok, _} ->
        Sub.forget(h)

      {:error, %Error{code: :not_found}} ->
        :ok

      other ->
        raise "unable to clean up fixture: #{inspect(other)}"
    end
  end

  def recovery_dir do
    Path.join(
      System.tmp_dir!(),
      "sub-test-" <> Base.url_encode64(:crypto.strong_rand_bytes(12), padding: false)
    )
  end

  def state_dir do
    dir = recovery_dir()
    File.mkdir!(dir)
    if not match?({:win32, _}, :os.type()), do: File.chmod!(dir, 0o700)
    dir
  end

  # Use the same OS file-lock primitive as native custody. The fixture exits
  # only after acquiring the lock; its own direct guardian bounds failure and
  # cleans up the blocked waiter if the deadline is exceeded.
  def await_unlocked(path, timeout) do
    h = session(["wait-lock", path], lifetime: :terminate_on_vm_exit)
    assert {:ok, %{root_exit: exit, cleanup: {:confirmed, _}}} = Sub.wait(h, timeout: timeout)
    assert exit in [{:code, 0}, {:windows_code, 0}]
    assert :ok = Sub.forget(h)
  end

  def read_all(h, channel, cursor \\ 0, chunks \\ []) do
    case Sub.read(h, channel, cursor, timeout: 10_000, max_bytes: 4096) do
      {:ok, %ReadResult{eof?: true}} ->
        IO.iodata_to_binary(Enum.reverse(chunks))

      {:ok, %ReadResult{gap: gap}} when not is_nil(gap) ->
        flunk("unexpected output gap #{inspect(gap)}")

      {:ok, %ReadResult{data: data, next_cursor: next}} ->
        assert :ok = Sub.ack(h, channel, next)
        read_all(h, channel, next, [data | chunks])

      other ->
        flunk("read failed #{inspect(other)}")
    end
  end

  def read_until(h, channel, marker, cursor \\ 0) do
    read_until(h, channel, marker, cursor, <<>>, System.monotonic_time(:millisecond) + 10_000)
  end

  defp read_until(h, channel, marker, cursor, accumulated, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      flunk("fixture marker #{inspect(marker)} missing; received #{inspect(accumulated)}")
    end

    case Sub.read(h, channel, cursor, timeout: remaining) do
      {:ok, %ReadResult{data: data, gap: nil, eof?: false, next_cursor: next}} ->
        value = accumulated <> data

        if :binary.match(value, marker) != :nomatch,
          do: {value, next},
          else: read_until(h, channel, marker, next, value, deadline)

      other ->
        flunk(
          "fixture marker #{inspect(marker)} missing; received #{inspect(accumulated)}; read returned #{inspect(other)}"
        )
    end
  end

  def send_bytes(h, bytes) do
    assert {:ok, receipt} = Sub.write(h, bytes)
    assert {:ok, %{state: :written, written_bytes: n}} = Sub.await_write(h, receipt.op_id, 10_000)
    assert n == byte_size(bytes)
    receipt
  end
end
