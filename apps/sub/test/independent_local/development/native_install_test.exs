defmodule SubInd.Local.NativeInstallTest do
  use ExUnit.Case, async: true
  alias SubInd.Local.Artifacts
  @moduletag :slow
  alias Mix.Tasks.Compile.SubNative.Native

  test "unchanged verified install is noop but missing or corrupt evidence is observed" do
    dir = SubInd.Local.TestFixture.private_dir!(:installation)
    assert {:ok, %{path: source}} = Artifacts.verified()
    bytes = File.read!(source)
    {:ok, target} = SubCore.Host.Artifact.target()
    args = [bytes, target, "source", nil, dir, Mix.Project.config()[:version], "subd_ind"]
    assert :ok = apply(Native, :install!, args)
    manifest = Path.join(dir, "installed-subd_ind.json")
    fields = [:size, :mtime, :ctime, :mode, :inode]
    first = File.stat!(manifest, time: :posix) |> Map.take(fields)

    %{"name" => name, "product" => "subd_ind", "package_version" => version} =
      JSON.decode!(File.read!(manifest))

    assert version == Mix.Project.config()[:version]
    installed = Path.join([dir, "native", name])
    first_binary = File.stat!(installed, time: :posix) |> Map.take(fields)
    assert :noop = apply(Native, :install!, args)
    assert Map.take(File.stat!(manifest, time: :posix), fields) == first
    assert Map.take(File.stat!(installed, time: :posix), fields) == first_binary

    if not match?({:win32, _}, :os.type()) do
      File.chmod!(installed, 0o600)
      assert :ok = apply(Native, :install!, args)
      assert :erlang.band(File.stat!(installed).mode, 0o7777) == 0o700
      assert :noop = apply(Native, :install!, args)
    end

    File.rm!(manifest)
    assert :ok = apply(Native, :install!, args)
    assert JSON.decode!(File.read!(manifest))["name"] == name
    File.rm!(installed)
    assert :ok = apply(Native, :install!, args)
    File.write!(installed, "corrupt")

    assert_raise Mix.Error, ~r/native artifact integrity failure/, fn ->
      apply(Native, :install!, args)
    end
  end
end
