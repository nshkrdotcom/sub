defmodule SubBuild.Foundation.Signature do
  @moduledoc false
  alias SubBuild.Foundation.Source

  # This verifier signs final executable bytes under the already-approved
  # publisher/timestamp policy. It cannot manufacture a signature or select a
  # developer certificate. All command tools are exact caller-selected pins.
  def sign!(path, nil, target, _root, _evidence, _commands) do
    if String.ends_with?(target, "-windows-msvc"),
      do: raise(ArgumentError, "composition native Windows requires the approved production signing configuration")
    %{"policy" => "native-linux-no-authenticode", "artifact" => Source.pin!(path)}
  end
  def sign!(path, config_pin, target, root, evidence, commands) do
    true = String.ends_with?(target, "-windows-msvc") and match?({:win32, _}, :os.type())
    false = is_binary(System.get_env("SUB_DEV_SIGNING"))
    Source.verify_pin!(config_pin)
    true = config_pin["bytes"] in 1..4096
    config = Source.json!(config_pin["path"])
    Source.exact!(config, ~w(policy_id powershell powershell_sha256 publisher_thumbprint release_script_sha256 signtool signtool_sha256 store_location store_name timestamp_url))
    for {_, value} <- config do
      true = is_binary(value) and byte_size(value) in 1..2048 and not String.contains?(value, <<0>>)
    end
    script = Path.join(root, "scripts/release-sign.ps1")
    pins = for {path, digest} <- [{config["powershell"], config["powershell_sha256"]},
        {config["signtool"], config["signtool_sha256"]}, {script, config["release_script_sha256"]}] do
      true = Path.type(path) == :absolute and Source.digest?(digest)
      pin = Source.pin!(path)
      true = pin["sha256"] == digest
      pin
    end
    receipt = Path.join(evidence, "signature-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower) <> ".json")
    args = ["-NoProfile", "-NonInteractive", "-File", script, "-Path", path,
      "-Target", target, "-SignTool", config["signtool"], "-Thumbprint", config["publisher_thumbprint"],
      "-PolicyId", config["policy_id"]] ++
      SubBuild.Qualification.Command.NativeScope.signing_arguments!(root, commands)
    signed = SubBuild.Qualification.Command.scope!(config["powershell"], args ++
      ["-StoreLocation", config["store_location"], "-StoreName", config["store_name"],
       "-TimestampUrl", config["timestamp_url"], "-Receipt", receipt],
      cd: root, audit: commands, timeout: 1_800_000, max_output: 1_048_576)
    verified = SubBuild.Qualification.Command.scope!(config["powershell"], args ++ ["-VerifyOnly"],
      cd: root, audit: commands, timeout: 1_800_000, max_output: 1_048_576)
    Enum.each(pins, &Source.verify_pin!/1)
    Source.verify_pin!(config_pin)
    result = Source.json!(receipt)
    Source.exact!(result, ~w(schema target policy_id publisher_thumbprint trust timestamp_required artifacts))
    true = result["schema"] == "sub.signature-receipt/1" and result["target"] == target
    true = result["policy_id"] == config["policy_id"] and result["publisher_thumbprint"] == config["publisher_thumbprint"]
    true = result["trust"] == "release" and result["timestamp_required"] == true
    [artifact] = result["artifacts"]
    Source.exact!(artifact, ~w(path sha256 size embedded_signatures))
    true = artifact["embedded_signatures"] in 1..128
    pin = Source.pin!(path)
    true = artifact["path"] == pin["path"] and artifact["sha256"] == pin["sha256"] and artifact["size"] == pin["bytes"]
    %{"policy" => result, "receipt" => Source.pin!(receipt), "artifact" => pin,
      "commands" => Enum.map([signed, verified], fn command ->
        command |> Map.delete(:output) |> Map.new(fn {key, value} -> {to_string(key), value} end)
      end)}
  end
end
