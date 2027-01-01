defmodule SubInd.Local.NativeInstallTest do
  use ExUnit.Case, async: true
  alias SubInd.Local.Artifacts
  @moduletag :slow
  alias Mix.Tasks.Compile.SubNative.Native

  test "unchanged verified install is noop but missing or corrupt evidence is observed" do
    dir = SubInd.Local.TestFixture.private_dir!(:installation)
    store = SubInd.Local.TestFixture.private_dir!(:installation)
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
      "subd_ind",
      store
    ]

    assert :ok = apply(Native, :install!, args)
    manifest = Path.join(dir, "installed-subd_ind.json")
    fields = [:size, :mtime, :ctime, :mode, :inode]
    first = File.stat!(manifest, time: :posix) |> Map.take(fields)

    %{
      "sha256" => hash,
      "variant" => _variant,
      "product" => "subd_ind",
      "family_version" => version
    } =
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
end
