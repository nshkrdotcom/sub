defmodule SubTest.NativeInstallation do
  @moduledoc false
  alias SubCore.Host.NativeManifest

  def entry(root, receipt) do
    path = Path.join([root, "manifests", receipt["manifest_sha256"] <> ".json"])
    manifest = JSON.decode!(File.read!(path))

    Enum.find(
      manifest["products"],
      &(&1["product"] == receipt["product"] and
          &1["target"] == receipt["target"] and &1["variant"] == receipt["variant"])
    )
  end

  def helper(root, receipt) do
    entry = entry(root, receipt)

    Path.join([
      receipt["store_root"],
      receipt["family_version"],
      receipt["target"],
      entry["sha256"],
      NativeManifest.installed_name(entry)
    ])
  end

  # This is an isolated negative fixture: alter a real manifest's selected
  # entry and pin the exact altered bytes. No fake bytes are executed.
  def replace_entry(root, receipt, changes) do
    entry = Map.merge(entry(root, receipt), changes)

    manifest = %{
      "schema" => "sub.native/2",
      "family_version" => receipt["family_version"],
      "protocol" => %{"major" => 3, "minor" => 0},
      "products" => [entry]
    }

    raw = JSON.encode!(manifest)
    pin = digest(raw)
    File.mkdir_p!(Path.join(root, "manifests"))
    File.write!(Path.join([root, "manifests", pin <> ".json"]), raw)
    %{receipt | "manifest_sha256" => pin, "sha256" => entry["sha256"]}
  end

  def inert(root, receipt) do
    bytes =
      "inert negative artifact: " <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)

    hash = digest(bytes)

    name =
      NativeManifest.asset_name(receipt["product"], receipt["target"], receipt["variant"], hash)

    replacement =
      replace_entry(root, receipt, %{"name" => name, "sha256" => hash, "size" => byte_size(bytes)})

    path = helper(root, replacement)
    File.mkdir_p!(Path.dirname(path))
    File.write!(path, bytes, [:binary, :exclusive])
    unless match?({:win32, _}, :os.type()), do: File.chmod!(path, 0o700)
    {path, replacement}
  end

  defp digest(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
end
