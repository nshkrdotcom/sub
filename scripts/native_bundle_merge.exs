defmodule SubBuild.NativeBundleMerge do
  @moduledoc false
  alias SubCore.Host.NativeManifest

  def run(argv) do
    {opts, [], []} =
      OptionParser.parse(argv,
        strict: [inputs: [:string, :keep], output: [:string, :keep], scope: [:string, :keep]]
      )

    true = Enum.sort(Keyword.keys(opts)) == [:inputs, :output, :scope]
    scope = Keyword.fetch!(opts, :scope)
    true = scope in ["helpers", "agents"]
    output = Keyword.fetch!(opts, :output)
    true = Path.type(output) == :absolute

    {:ok, %{"schema" => "sub.native-merge-inputs/1", "bundles" => bundles} = input} =
      opts |> Keyword.fetch!(:inputs) |> File.read!() |> SubCore.Wire.Codec.decode()

    true = map_size(input) == 2 and is_list(bundles) and length(bundles) == 4

    rows =
      Enum.flat_map(bundles, fn row ->
        true = Enum.sort(Map.keys(row)) == ~w(directory manifest_sha256 target)

        true =
          Path.type(row["directory"]) == :absolute and row["target"] in NativeManifest.targets()

        %File.Stat{type: :directory} = File.lstat!(row["directory"])
        path = Path.join(row["directory"], "native-manifest.json")
        %File.Stat{type: :regular, size: size} = File.lstat!(path)
        true = size in 1..65_536
        raw = File.read!(path)
        true = digest(raw) == row["manifest_sha256"]
        {:ok, manifest} = NativeManifest.decode(raw)
        "0.1.0" = manifest["family_version"]
        true = Enum.all?(manifest["products"], &(&1["target"] == row["target"]))

        selected =
          Enum.filter(manifest["products"], fn entry ->
            if scope == "helpers",
              do: entry["product"] in ["subd", "subd_ind"],
              else: entry["product"] == "sub-agent"
          end)

        expected =
          if scope == "helpers",
            do: [{"subd", "full"}, {"subd", "lean"}, {"subd_ind", "full"}, {"subd_ind", "lean"}],
            else: [
              {"sub-agent", "combined"},
              {"sub-agent", "direct"},
              {"sub-agent", "independent"}
            ]

        ^expected = Enum.sort(Enum.map(selected, &{&1["product"], &1["variant"]}))

        Enum.map(selected, fn entry ->
          true = entry["provenance"]["kind"] == "release"

          if String.ends_with?(entry["target"], "-windows-msvc") do
            "release" = entry["signature_policy"]["trust"]
            true = entry["signature_policy"]["timestamp_required"]
          end

          source = Path.join(row["directory"], entry["name"])
          %File.Stat{type: :regular, size: bytes} = File.lstat!(source)
          true = bytes == entry["size"]
          payload = File.read!(source)
          true = digest(payload) == entry["sha256"]
          {entry, payload}
        end)
      end)

    targets = bundles |> Enum.map(& &1["target"]) |> Enum.sort()
    true = targets == Enum.sort(NativeManifest.targets())

    rows =
      Enum.sort_by(rows, fn {entry, _} ->
        {entry["target"], entry["product"], entry["variant"]}
      end)

    manifest = %{
      "schema" => "sub.native/2",
      "family_version" => "0.1.0",
      "protocol" => %{"major" => 3, "minor" => 0},
      "products" => Enum.map(rows, &elem(&1, 0))
    }

    :ok = NativeManifest.validate(manifest)
    raw = JSON.encode!(manifest)
    {:ok, ^manifest} = NativeManifest.decode(raw)
    File.mkdir_p!(Path.dirname(output))
    File.mkdir!(output)

    for {entry, payload} <- rows do
      destination = Path.join(output, entry["name"])
      File.write!(destination, payload, [:binary, :exclusive, :sync])

      File.chmod!(
        destination,
        if(String.ends_with?(entry["target"], "-windows-msvc"), do: 0o600, else: 0o700)
      )

      true = digest(File.read!(destination)) == entry["sha256"]
    end

    File.write!(Path.join(output, "native-manifest.json"), raw, [:exclusive, :sync])

    true =
      Enum.sort(File.ls!(output)) ==
        Enum.sort(["native-manifest.json" | Enum.map(rows, fn {entry, _} -> entry["name"] end)])

    IO.puts(
      JSON.encode!(%{
        schema: "sub.native-merge-result/1",
        scope: scope,
        manifest_sha256: digest(raw),
        files: length(rows) + 1,
        status: "pinned_final_bytes_merged_signature_execution_retained_in_native_host_receipts"
      })
    )
  end

  defp digest(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
end

SubBuild.NativeBundleMerge.run(System.argv())
