defmodule Sub.NativeInstallTest do
  use ExUnit.Case, async: true
  alias SubCore.Host.{Artifact, NativeManifest}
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

  test "Windows source signing is optional and cannot stand in for release signing" do
    assert {:ok, %{entry: entry, manifest: manifest}} = Artifact.installed(:sub, "subd_ind")
    target = "x86_64-pc-windows-msvc"
    name = NativeManifest.asset_name(entry["product"], target, entry["variant"], entry["sha256"])

    validate = fn kind, policy ->
      row = %{entry | "target" => target, "name" => name, "signature_policy" => policy}

      NativeManifest.validate(%{
        manifest
        | "products" => [put_in(row, ["provenance", "kind"], kind)]
      })
    end

    dev = %{
      "policy_id" => "sub-development",
      "trust" => "development",
      "publisher_thumbprint" => String.duplicate("A", 40),
      "timestamp_required" => false
    }

    release = %{
      dev
      | "policy_id" => "publisher",
        "trust" => "release",
        "timestamp_required" => true
    }

    assert :ok = validate.("source", nil)
    assert :ok = validate.("source", dev)
    assert :ok = validate.("release", release)
    assert {:error, :manifest_identity} = validate.("source", release)

    for policy <- [nil, dev, %{release | "timestamp_required" => false}] do
      assert {:error, :manifest_identity} = validate.("release", policy)
    end
  end

  for product <- ~w(subd subd_ind) do
    @tag :slow
    test "#{product} installation preserves intact files, repairs missing files and refuses changed bytes" do
      check_install(unquote(product))
    end
  end

  defp check_install(product) do
    dir = Sub.TestFixture.private_dir!(:installation)
    store = Sub.TestFixture.private_dir!(:installation)
    assert {:ok, %{path: source, target: target}} = Artifact.installed(:sub, product)
    bytes = File.read!(source)
    version = Mix.Project.config()[:version]
    install = fn -> Native.install!(bytes, target, dir, version, product, store) end

    assert :ok = install.()
    manifest = Path.join(dir, Artifact.manifest_name(product))
    fields = [:size, :mtime, :ctime, :mode, :inode]
    first = File.stat!(manifest, time: :posix) |> Map.take(fields)

    receipt = JSON.decode!(File.read!(manifest))

    assert %{
             "sha256" => hash,
             "variant" => _,
             "product" => ^product,
             "family_version" => ^version
           } =
             receipt

    installed = SubTest.NativeInstallation.helper(dir, receipt)
    first_binary = File.stat!(installed, time: :posix) |> Map.take(fields)
    assert :noop = install.()
    assert Map.take(File.stat!(manifest, time: :posix), fields) == first
    assert Map.take(File.stat!(installed, time: :posix), fields) == first_binary

    if not match?({:win32, _}, :os.type()) do
      File.chmod!(installed, 0o600)
      assert :ok = install.()
      assert :erlang.band(File.stat!(installed).mode, 0o7777) == 0o700
      assert :noop = install.()
    end

    File.rm!(manifest)
    assert :ok = install.()
    assert JSON.decode!(File.read!(manifest))["sha256"] == hash
    File.rm!(installed)
    assert :ok = install.()
    File.write!(installed, "corrupt")

    assert_raise Mix.Error, ~r/immutable native asset changed/, fn ->
      install.()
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
