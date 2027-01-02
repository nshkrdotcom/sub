defmodule SubCore.Host.NativeManifest do
  @moduledoc false
  alias SubCore.Wire.Codec
  @max_manifest 65_536
  @targets ~w(x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-pc-windows-msvc aarch64-pc-windows-msvc)
  @products ~w(subd subd_ind sub-agent)
  @entry_keys ~w(capabilities features name product provenance sha256 signature_policy size target variant)
  @identifier ~r/\A[a-zA-Z0-9][a-zA-Z0-9_.+-]{0,63}\z/
  @hash ~r/\A[0-9a-f]{64}\z/

  def decode(raw) when is_binary(raw) and byte_size(raw) in 1..@max_manifest do
    with {:ok, value} <- Codec.decode(raw), :ok <- validate(value), do: {:ok, value}
  end

  def decode(_), do: {:error, :manifest_size}

  def validate(
        %{
          "schema" => "sub.native/2",
          "family_version" => version,
          "protocol" => %{"major" => 3, "minor" => 0} = protocol,
          "products" => entries
        } = manifest
      )
      when map_size(manifest) == 4 and map_size(protocol) == 2 and is_list(entries) do
    with true <- identifier?(version),
         true <- length(entries) in 1..32,
         true <- Enum.all?(entries, &entry?/1),
         keys = Enum.map(entries, &{&1["product"], &1["target"], &1["variant"]}),
         true <- length(Enum.uniq(keys)) == length(keys),
         names = Enum.map(entries, & &1["name"]),
         true <- length(Enum.uniq_by(names, &String.downcase/1)) == length(names),
         true <-
           Enum.sum(Enum.map(entries, &(1 + length(&1["features"]) + length(&1["capabilities"])))) <=
             64 do
      :ok
    else
      _ -> {:error, :manifest_identity}
    end
  end

  def validate(_), do: {:error, :manifest_identity}

  def select(raw, product, target, variant, version) do
    with {:ok, manifest} <- decode(raw),
         true <- manifest["family_version"] == version,
         [entry] <-
           Enum.filter(
             manifest["products"],
             &(&1["product"] == product and
                 &1["target"] == target and &1["variant"] == variant)
           ) do
      {:ok, manifest, entry}
    else
      _ -> {:error, :manifest_selection}
    end
  end

  def hash?(text), do: is_binary(text) and Regex.match?(@hash, text)
  def identifier?(text), do: is_binary(text) and Regex.match?(@identifier, text)
  def targets, do: @targets

  # The immutable installation directory already binds target and digest.
  def installed_name(%{"product" => product, "target" => target}) do
    if String.ends_with?(target, "-windows-msvc"), do: product <> ".exe", else: product
  end

  def asset_name(product, target, variant, hash) do
    suffix = if String.ends_with?(target, "-windows-msvc"), do: ".exe", else: ""
    "#{product}-#{target}-#{variant}-#{hash}#{suffix}"
  end

  defp entry?(entry) when is_map(entry) do
    Enum.sort(Map.keys(entry)) == @entry_keys and
      entry["product"] in @products and entry["target"] in @targets and
      variant?(entry["product"], entry["variant"], entry["features"]) and
      strings?(entry["capabilities"]) and hash?(entry["sha256"]) and
      is_integer(entry["size"]) and entry["size"] in 1..67_108_864 and
      entry["name"] ==
        asset_name(entry["product"], entry["target"], entry["variant"], entry["sha256"]) and
      provenance?(entry["provenance"]) and
      signature?(entry["target"], entry["provenance"]["kind"], entry["signature_policy"])
  end

  defp entry?(_), do: false

  defp strings?(items) when is_list(items),
    do:
      length(items) <= 64 and Enum.all?(items, &identifier?/1) and
        Enum.sort(Enum.uniq(items)) == items

  defp strings?(_), do: false
  defp variant?(product, "full", ["managed"]) when product in ["subd", "subd_ind"], do: true
  defp variant?(product, "lean", []) when product in ["subd", "subd_ind"], do: true
  defp variant?("sub-agent", "combined", ["direct", "independent"]), do: true
  defp variant?("sub-agent", "direct", ["direct"]), do: true
  defp variant?("sub-agent", "independent", ["independent"]), do: true
  defp variant?(_, _, _), do: false

  defp provenance?(
         %{
           "kind" => kind,
           "source_sha256" => source,
           "toolchain" => toolchain,
           "build_id" => build
         } = value
       )
       when map_size(value) == 4,
       do:
         kind in ["source", "release"] and hash?(source) and identifier?(toolchain) and
           identifier?(build)

  defp provenance?(_), do: false

  defp signature?(target, kind, nil),
    do: kind == "source" or not String.ends_with?(target, "-windows-msvc")

  defp signature?(
         target,
         kind,
         %{
           "policy_id" => id,
           "trust" => trust,
           "publisher_thumbprint" => thumb,
           "timestamp_required" => timestamp
         } = policy
       )
       when map_size(policy) == 4 and is_binary(thumb) do
    String.ends_with?(target, "-windows-msvc") and Regex.match?(~r/\A[0-9A-F]{40}\z/, thumb) and
      case {kind, trust, timestamp} do
        {"source", "development", false} -> id == "sub-development"
        {"release", "release", true} -> identifier?(id)
        _ -> false
      end
  end

  defp signature?(_, _, _), do: false
end
