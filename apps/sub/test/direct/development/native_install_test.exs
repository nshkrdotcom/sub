defmodule Sub.NativeInstallTest do
  use ExUnit.Case, async: true
  alias Sub.Transport.Artifacts
  @moduletag :slow
  alias Mix.Tasks.Compile.SubNative.Native

  test "unchanged verified install is noop but missing or corrupt evidence is observed" do
    dir = Sub.TestFixture.private_dir!(:installation)
    assert {:ok, %{path: source}} = Artifacts.verified()
    bytes = File.read!(source)
    {:ok, target} = SubCore.Host.Artifact.target()
    args = [bytes, target, "source", nil, dir, Mix.Project.config()[:version]]
    assert :ok = apply(Native, :install!, args)
    manifest = Path.join(dir, "installed-subd.json")
    fields = [:size, :mtime, :ctime, :mode, :inode]
    first = File.stat!(manifest, time: :posix) |> Map.take(fields)

    %{"name" => name, "product" => "subd", "package_version" => version} =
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

  test "clean removes both installations and fixtures without removing unrelated files" do
    dir = Sub.TestFixture.private_dir!(:installation)

    for name <-
          ~w(installed-subd.json installed-subd_ind.json native/subd native/subd_ind test-fixtures/startup_fixture other) do
      path = Path.join(dir, name)
      File.mkdir_p!(Path.dirname(path))
      File.write!(path, "old")
    end

    assert :ok = Native.clean(dir)
    assert :ok = Native.clean(dir)
    assert File.ls!(dir) == ["other"]
  end
end
