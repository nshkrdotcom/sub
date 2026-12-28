defmodule Sub.NativeInstallTest do
  use ExUnit.Case, async: true
  alias Sub.Transport.Artifacts
  @moduletag :slow
  Code.require_file("build/native.exs", Mix.Project.deps_paths()[:sub_core])

  test "unchanged verified install is noop but missing or corrupt evidence is observed" do
    dir = Sub.TestFixture.private_dir!(:installation)
    assert {:ok, %{path: source}} = Artifacts.verified()
    bytes = File.read!(source)
    {:ok, target} = SubCore.Artifact.target()
    args = [bytes, target, "source", nil, dir, Mix.Project.config()[:version]]
    assert :ok = apply(SubBuild.Native, :install!, args)
    manifest = Path.join(dir, "installed-native.json")
    fields = [:size, :mtime, :ctime, :mode, :inode]
    first = File.stat!(manifest, time: :posix) |> Map.take(fields)
    name = JSON.decode!(File.read!(manifest))["name"]
    installed = Path.join([dir, "native", name])
    first_binary = File.stat!(installed, time: :posix) |> Map.take(fields)
    assert :noop = apply(SubBuild.Native, :install!, args)
    assert Map.take(File.stat!(manifest, time: :posix), fields) == first
    assert Map.take(File.stat!(installed, time: :posix), fields) == first_binary

    if not match?({:win32, _}, :os.type()) do
      File.chmod!(installed, 0o600)
      assert :ok = apply(SubBuild.Native, :install!, args)
      assert :erlang.band(File.stat!(installed).mode, 0o7777) == 0o700
      assert :noop = apply(SubBuild.Native, :install!, args)
    end

    File.rm!(manifest)
    assert :ok = apply(SubBuild.Native, :install!, args)
    assert JSON.decode!(File.read!(manifest))["name"] == name
    File.rm!(installed)
    assert :ok = apply(SubBuild.Native, :install!, args)
    File.write!(installed, "corrupt")

    assert_raise Mix.Error, ~r/native artifact integrity failure/, fn ->
      apply(SubBuild.Native, :install!, args)
    end
  end
end
