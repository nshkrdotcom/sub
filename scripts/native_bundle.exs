defmodule SubBuild.NativeBundle do
  @moduledoc false
  alias SubCore.Host.NativeManifest

  @products [
    {"sub-native", "subd", "full", ["managed"], ["bootstrap", "managed_data"]},
    {"sub-native", "subd", "lean", [], ["bootstrap"]},
    {"sub-independent", "subd_ind", "full", ["managed"], ["bootstrap", "managed_data"]},
    {"sub-independent", "subd_ind", "lean", [], ["bootstrap"]},
    {"sub-agent", "sub-agent", "combined", ["direct", "independent"], ["direct", "independent"]},
    {"sub-agent", "sub-agent", "direct", ["direct"], ["direct"]},
    {"sub-agent", "sub-agent", "independent", ["independent"], ["independent"]}
  ]

  def run(argv) do
    {opts, [], []} =
      OptionParser.parse(argv,
        strict: [
          target: [:string, :keep],
          output: [:string, :keep],
          signing: [:string, :keep],
          rustup: [:string, :keep]
        ]
      )

    true = length(opts) == length(Enum.uniq_by(opts, &elem(&1, 0)))
    target = Keyword.fetch!(opts, :target)
    output = Keyword.fetch!(opts, :output)

    unless target in NativeManifest.targets() and Path.type(output) == :absolute,
      do: raise("select one required native target and a fresh absolute output directory")

    unless SubCore.Host.Artifact.target() == {:ok, target},
      do:
        raise(
          "bundle sealing runs on its native target host; cross-built bytes remain unsealed until this producer runs there"
        )

    File.mkdir_p!(Path.dirname(output))
    File.mkdir!(output)
    root = Keyword.fetch!(Mix.Project.config(), :sub_source_root)
    native = Path.join(root, "native")
    %File.Stat{type: :regular} = File.lstat!(Path.join(native, "Cargo.lock"))
    rustup = opts[:rustup] || System.find_executable("rustup") || raise("rustup unavailable")
    toolchain = File.read!(Path.join(native, "rust-toolchain")) |> String.trim()
    # Development signatures are a distinct trust policy and cannot become
    # production signatures by hashing or copying their existing bytes.
    if System.get_env("SUB_DEV_SIGNING"),
      do:
        raise(
          "production bundle requires its release build environment; development signing is active"
        )

    signing = signing!(opts[:signing], target, root)
    source = Mix.Tasks.Compile.SubNative.Native.source_provenance!("source")

    provenance = %{
      source
      | "kind" => "release",
        "build_id" => Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    }

    audit = Path.join(output, "build-observations.jsonl")
    run!(rustup, ["run", toolchain, "rustc", "--version", "--verbose"], native, audit)
    run!(rustup, ["run", toolchain, "cargo", "--version"], native, audit)

    entries =
      for {package, binary, variant, features, capabilities} <- @products do
        target_dir = Path.join([output, "build", binary <> "-" <> variant])

        args = [
          "run",
          toolchain,
          "cargo",
          "build",
          "--locked",
          "--release",
          "--target",
          target,
          "--target-dir",
          target_dir,
          "-p",
          package,
          "--bin",
          binary,
          "--no-default-features"
        ]

        args = if features == [], do: args, else: args ++ ["--features", Enum.join(features, ",")]
        run!(rustup, args, native, audit)
        suffix = if String.ends_with?(target, "-windows-msvc"), do: ".exe", else: ""
        path = Path.join([target_dir, target, "release", binary <> suffix])
        %File.Stat{type: :regular} = File.lstat!(path)
        signature = sign!(path, signing, target, root, output, binary <> "-" <> variant, audit)

        expected =
          if binary == "sub-agent",
            do: "sub-agent 0.2.0 agent 2.0 protocol 3.0",
            else: "#{binary} 0.2.0 protocol 3.0"

        {:ok, reported} =
          SubCore.Host.NativeCommand.run(
            path,
            ["version"],
            System.monotonic_time(:millisecond) + 5000
          )

        unless String.trim(reported) == expected,
          do:
            raise(
              "native product identity does not match frozen SP3/agent2; no manifest may be sealed"
            )

        bytes = File.read!(path)
        if byte_size(bytes) not in 1..67_108_864, do: raise("invalid native product size")
        hash = digest(bytes)
        name = NativeManifest.asset_name(binary, target, variant, hash)
        File.write!(Path.join(output, name), bytes, [:binary, :exclusive, :sync])
        unless suffix == ".exe", do: File.chmod!(Path.join(output, name), 0o700)

        %{
          "product" => binary,
          "target" => target,
          "variant" => variant,
          "features" => features,
          "capabilities" => capabilities,
          "size" => byte_size(bytes),
          "sha256" => hash,
          "name" => name,
          "signature_policy" => signature,
          "provenance" => provenance
        }
      end

    manifest = %{
      "schema" => "sub.native/2",
      "family_version" => "0.2.0",
      "protocol" => %{"major" => 3, "minor" => 0},
      "products" => entries
    }

    :ok = NativeManifest.validate(manifest)
    raw = JSON.encode!(manifest)
    {:ok, ^manifest} = NativeManifest.decode(raw)
    # Seal after signing/timestamp verification and hashing final bytes.
    File.write!(Path.join(output, "native-manifest.json"), raw, [:exclusive, :sync])

    for entry <- entries do
      bytes = File.read!(Path.join(output, entry["name"]))
      true = digest(bytes) == entry["sha256"] and byte_size(bytes) == entry["size"]
      verify_extracted_signature!(Path.join(output, entry["name"]), signing, target, root, audit)
    end

    File.write!(Path.join(output, "native-manifest.sha256"), digest(raw) <> "\n", [
      :exclusive,
      :sync
    ])

    IO.puts(
      JSON.encode!(%{
        schema: "sub.native-bundle-result/1",
        manifest_sha256: digest(raw),
        target: target,
        products: length(entries),
        status: "built_signed_and_sealed_not_host_qualified"
      })
    )
  end

  defp signing!(nil, target, _root) do
    if String.ends_with?(target, "-windows-msvc"),
      do: raise("Windows requires an explicit production signing configuration")

    nil
  end

  defp signing!(path, target, root) do
    unless String.ends_with?(target, "-windows-msvc") and match?({:win32, _}, :os.type()),
      do: raise("production Authenticode verification requires a native Windows signing host")

    %File.Stat{type: :regular, size: size} = File.lstat!(path)
    unless size in 1..4096, do: raise("signing configuration size")
    {:ok, config} = SubCore.Wire.Codec.decode(File.read!(path))

    expected =
      ~w(policy_id powershell powershell_sha256 publisher_thumbprint release_script_sha256 signtool signtool_sha256 store_location store_name timestamp_url)

    unless Enum.sort(Map.keys(config)) == expected and
             Enum.all?(config, fn {_, value} ->
               is_binary(value) and byte_size(value) in 1..2048 and
                 not String.contains?(value, <<0>>)
             end),
           do: raise("invalid production signing configuration")

    signing_pins!(config, root)
    config
  end

  defp signing_pins!(config, root) do
    for {path, expected} <- [
          {config["powershell"], config["powershell_sha256"]},
          {config["signtool"], config["signtool_sha256"]},
          {Path.join(root, "scripts/release-sign.ps1"), config["release_script_sha256"]}
        ] do
      unless is_binary(path) and Path.type(path) == :absolute and is_binary(expected) and
               Regex.match?(~r/\A[0-9a-f]{64}\z/, expected),
             do: raise("missing configured signing tool pin")

      %File.Stat{type: :regular, size: size} = File.lstat!(path)

      unless size in 1..134_217_728 and digest(File.read!(path)) == expected,
        do: raise("configured signing tool bytes do not match their approved identity")
    end
  end

  defp signing_run!(config, args, root, audit) do
    signing_pins!(config, root)
    result = run!(config["powershell"], args, root, audit)
    signing_pins!(config, root)
    result
  end

  defp sign!(_path, nil, _target, _root, _output, _label, _audit), do: nil

  defp sign!(path, config, target, root, output, label, audit) do
    receipt = Path.join(output, "signature-#{label}.json")

    args =
      signing_args(path, config, target, root) ++
        [
          "-StoreLocation",
          config["store_location"],
          "-StoreName",
          config["store_name"],
          "-TimestampUrl",
          config["timestamp_url"],
          "-Receipt",
          receipt
        ]

    signing_run!(config, args, root, audit)
    {:ok, result} = SubCore.Wire.Codec.decode(File.read!(receipt))

    [%{"path" => ^path, "sha256" => hash, "size" => size, "embedded_signatures" => signatures}] =
      result["artifacts"]

    true = is_integer(signatures) and signatures in 1..128

    true =
      result["schema"] == "sub.signature-receipt/1" and result["target"] == target and
        result["policy_id"] == config["policy_id"] and
        result["publisher_thumbprint"] == config["publisher_thumbprint"] and
        result["trust"] == "release" and result["timestamp_required"] == true

    bytes = File.read!(path)
    true = digest(bytes) == hash and byte_size(bytes) == size

    %{
      "policy_id" => config["policy_id"],
      "trust" => "release",
      "publisher_thumbprint" => config["publisher_thumbprint"],
      "timestamp_required" => true
    }
  end

  defp verify_extracted_signature!(_path, nil, _target, _root, _audit), do: :ok

  defp verify_extracted_signature!(path, config, target, root, audit),
    do:
      signing_run!(
        config,
        signing_args(path, config, target, root) ++ ["-VerifyOnly"],
        root,
        audit
      )

  defp signing_args(path, config, target, root),
    do: [
      "-NoProfile",
      "-NonInteractive",
      "-File",
      Path.join(root, "scripts/release-sign.ps1"),
      "-Path",
      path,
      "-Target",
      target,
      "-SignTool",
      config["signtool"],
      "-Thumbprint",
      config["publisher_thumbprint"],
      "-PolicyId",
      config["policy_id"]
    ]

  defp run!(tool, args, cwd, audit) do
    result =
      Mix.Tasks.Compile.SubNative.Command.scope!(tool, args,
        cd: cwd,
        audit: Path.join(Path.dirname(audit), "commands"),
        timeout: 1_800_000,
        max_output: 8_388_608,
        env: [{"RUSTUP_AUTO_INSTALL", "0"}]
      )

    File.write!(audit, JSON.encode!(Map.delete(result, :output)) <> "\n", [:append, :sync])
    result.output
  end

  defp digest(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
end

SubBuild.NativeBundle.run(System.argv())
