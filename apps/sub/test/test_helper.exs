ExUnit.start()

defmodule Sub.TestFixture do
  @moduledoc false
  import ExUnit.Assertions

  def path do
    file = if match?({:win32, _}, :os.type()), do: "startup_fixture.exe", else: "startup_fixture"
    Path.join([to_string(:code.priv_dir(:sub)), "test-fixtures", file])
  end

  def private_dir! do
    windows = match?({:win32, _}, :os.type())
    base = if windows, do: Path.expand(System.tmp_dir!()), else: "/tmp"
    path = Path.join(base, Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
    fixture = path()

    case System.cmd(fixture, ["private-dir", path], stderr_to_stdout: true) do
      {_, 0} ->
        ExUnit.after_suite(fn
          %{failures: 0} ->
            {_, 0} = System.cmd(fixture, ["wait-retired", path])
            File.rm_rf!(path)

          _ ->
            IO.warn("Preserved private test directory #{path}")
        end)

        path

      {message, code} ->
        raise "private directory creation failed (#{code}): #{message}"
    end
  end

  def witness(path, pid, id) do
    expected = "#{pid} #{Base.encode16(id, case: :lower)}"
    check_marker(path, expected, System.monotonic_time(:millisecond) + 5000)
  end

  defp check_marker(path, expected, deadline) do
    case File.read(path) do
      {:ok, raw} ->
        if String.ends_with?(raw, "\n") do
          assert String.trim(raw) == expected
        else
          retry_witness(path, expected, deadline)
        end

      {:error, reason} when reason in [:enoent, :eacces, :eperm] ->
        retry_witness(path, expected, deadline)

      {:error, reason} ->
        flunk("root witness unavailable: #{inspect(reason)}")
    end
  end

  defp retry_witness(path, expected, deadline) do
    assert System.monotonic_time(:millisecond) < deadline
    Process.sleep(10)
    check_marker(path, expected, deadline)
  end
end
