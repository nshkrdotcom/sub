defmodule Sub.NativeInstallTest do
  use ExUnit.Case, async: true
  alias Sub.Transport.Artifacts
  alias Mix.Tasks.Compile.SubNative.Native

  test "native cache accepts an external OS path and rejects the package and its descendants" do
    source = Path.expand("source", System.tmp_dir!())
    cache = Path.expand("source-cache", System.tmp_dir!())
    assert Native.build_target!(source, :filename.nativename(cache)) == cache

    for path <- [source, Path.join(source, "native/target"), Path.join(cache, "../source/target")] do
      assert_raise Mix.Error, ~r/outside the immutable package/, fn ->
        Native.build_target!(source, :filename.nativename(path))
      end
    end
  end

  @tag :slow
  test "unchanged verified install is noop but missing or corrupt evidence is observed" do
    dir = Sub.TestFixture.private_dir!(:installation)
    store = Sub.TestFixture.private_dir!(:installation)
    assert {:ok, %{path: source}} = Artifacts.verified()
    bytes = File.read!(source)
    {:ok, target} = SubCore.Host.Artifact.target()

    args = [
      bytes,
      target,
      "source",
      Native.development_signing!(),
      dir,
      Mix.Project.config()[:version],
      "subd",
      store
    ]

    assert :ok = apply(Native, :install!, args)
    manifest = Path.join(dir, "installed-subd.json")
    fields = [:size, :mtime, :ctime, :mode, :inode]
    first = File.stat!(manifest, time: :posix) |> Map.take(fields)

    %{"sha256" => hash, "variant" => _variant, "product" => "subd", "family_version" => version} =
      JSON.decode!(File.read!(manifest))

    assert version == Mix.Project.config()[:version]
    installed = SubTest.NativeInstallation.helper(dir, JSON.decode!(File.read!(manifest)))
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
    assert JSON.decode!(File.read!(manifest))["sha256"] == hash
    File.rm!(installed)
    assert :ok = apply(Native, :install!, args)
    File.write!(installed, "corrupt")

    assert_raise Mix.Error, ~r/immutable native asset changed/, fn ->
      apply(Native, :install!, args)
    end
  end

  @tag :slow
  test "clean removes only staged assets; operational store is outside its deletion authority" do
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
