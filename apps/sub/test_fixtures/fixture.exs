defmodule Sub.TestFixture do
  @moduledoc false
  def path do
    file = if match?({:win32, _}, :os.type()), do: "startup_fixture.exe", else: "startup_fixture"
    Path.join([to_string(:code.priv_dir(:sub)), "test-fixtures", file])
  end

  def evidence?, do: System.get_env("SUB_TEST_EVIDENCE") == "1"

  def setup! do
    registrar!()

    ExUnit.after_suite(fn stats ->
      if stats.failures == 0 do
        for {_, path} <- Agent.get(__MODULE__, & &1), do: File.rm_rf!(path)
      end
    end)
  end

  def private_dir!(kind \\ :namespace) do
    windows = match?({:win32, _}, :os.type())
    base = if windows, do: Path.expand(System.tmp_dir!()), else: "/tmp"
    path = Path.join(base, Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
    fixture = path()

    case System.cmd(fixture, ["private-dir", path], stderr_to_stdout: true) do
      {_, 0} ->
        registrar!()

        Agent.update(__MODULE__, &[{kind, path} | &1])
        path

      {message, code} ->
        raise "private directory creation failed (#{code}): #{message}"
    end
  end

  defp registrar! do
    case Agent.start(fn -> [] end, name: __MODULE__) do
      {:ok, _} -> :ok
      {:error, {:already_started, _}} -> :ok
    end
  end

  def witness(path, pid, id, fixture \\ path()) do
    SubTest.Marker.expect!(fixture, path, "#{pid} #{Base.encode16(id, case: :lower)}\n")
  end
end
