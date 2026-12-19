ExUnit.start()

defmodule Sub.TestDirectory do
  @moduledoc false
  def new! do
    windows = match?({:win32, _}, :os.type())
    base = if windows, do: Path.expand(System.tmp_dir!()), else: "/tmp"
    path = Path.join(base, Base.encode16(:crypto.strong_rand_bytes(16), case: :lower))
    name = if windows, do: "startup_fixture.exe", else: "startup_fixture"
    fixture = Path.join([to_string(:code.priv_dir(:sub)), "test-fixtures", name])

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
end
