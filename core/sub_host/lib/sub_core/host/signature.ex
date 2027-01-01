defmodule SubCore.Host.Signature do
  @moduledoc false
  alias SubCore.Host.NativeCommand

  # Pass one complete command. PowerShell parses trailing -Command arguments
  # as source, including any spaces and metacharacters in an installation path.
  defp development_check(path, thumb) do
    """
    $ErrorActionPreference='Stop'
    $file=[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('#{Base.encode64(path)}'))
    $s=Get-AuthenticodeSignature -LiteralPath $file
    if ($s.SignatureType -ne 'Authenticode' -or -not $s.SignerCertificate -or
        $s.SignerCertificate.Thumbprint -cne '#{thumb}') { throw 'publisher mismatch' }
    if ($s.Status -ne 'Valid' -and ($s.Status -ne 'UnknownError' -or
        $s.StatusMessage -notlike '*terminated in a root certificate which is not trusted by the trust provider*')) {
      throw 'signature verification failed'
    }
    Write-Output 'verified'
    """
  end

  def verify(_path, nil, _target, _deadline), do: :ok

  def verify(
        path,
        %{
          "trust" => "release",
          "policy_id" => id,
          "publisher_thumbprint" => thumb,
          "timestamp_required" => true
        },
        target,
        deadline
      ) do
    policy = Application.get_env(:sub, :native_signature_policies, %{}) |> Map.get(id)

    with %{
           trust: "release",
           publisher_thumbprint: ^thumb,
           powershell: powershell,
           powershell_sha256: powershell_hash,
           signtool: signtool,
           signtool_sha256: signtool_hash,
           release_script: script,
           release_script_sha256: script_hash
         } <- policy,
         true <- target in ["x86_64-pc-windows-msvc", "aarch64-pc-windows-msvc"],
         {:ok, original} <- file_identity(path),
         :ok <- pinned(powershell, powershell_hash),
         :ok <- pinned(signtool, signtool_hash),
         :ok <- pinned(script, script_hash),
         {:ok, output} <-
           NativeCommand.run_external(
             powershell,
             [
               "-NoProfile",
               "-NonInteractive",
               "-File",
               script,
               "-Path",
               path,
               "-Target",
               target,
               "-SignTool",
               signtool,
               "-Thumbprint",
               thumb,
               "-PolicyId",
               id,
               "-VerifyOnly"
             ],
             deadline,
             max_bytes: 262_144
           ),
         {:ok, ^original} <- file_identity(path),
         :ok <- pinned(powershell, powershell_hash),
         :ok <- pinned(signtool, signtool_hash),
         :ok <- pinned(script, script_hash),
         {:ok, receipt} <-
           output
           |> String.split(["\r\n", "\n"], trim: true)
           |> List.last()
           |> SubCore.Wire.Codec.decode(),
         true <- release_receipt?(receipt, path, target, id, thumb, original) do
      :ok
    else
      error -> verification_error(error)
    end
  rescue
    _ -> {:error, :signature_policy}
  end

  # Opt-in checkout development trust remains distinct from production. It
  # cannot satisfy the release branch or produce a release receipt.
  def verify(
        path,
        %{
          "trust" => "development",
          "policy_id" => id,
          "publisher_thumbprint" => thumb,
          "timestamp_required" => false
        },
        _target,
        deadline
      ) do
    policies = Application.get_env(:sub, :native_signature_policies, %{})

    with %{trust: "development", publisher_thumbprint: ^thumb, powershell: powershell} <-
           Map.get_lazy(policies, id, fn -> development(id, "development", thumb) end),
         true <- Regex.match?(~r/\A[0-9A-F]{40}\z/, thumb),
         true <- absolute_tool?(powershell),
         {:ok, text} <-
           NativeCommand.run_external(
             powershell,
             ["-NoProfile", "-NonInteractive", "-Command", development_check(path, thumb)],
             deadline,
             max_bytes: 4096
           ),
         true <- String.trim(text) == "verified" do
      :ok
    else
      error -> verification_error(error)
    end
  end

  def verify(_, _, _, _), do: {:error, :signature_policy}

  defp verification_error({:error, %{reason: reason}})
       when reason in [:probe_capacity, :probe_timeout] do
    code = if reason == :probe_capacity, do: :busy, else: :timeout
    {:error, SubCore.Contract.Error.new(code, :artifact, :safe, %{effect: :not_applied})}
  end

  defp verification_error(_), do: {:error, :signature_policy}

  defp release_receipt?(
         %{
           "schema" => "sub.signature-receipt/1",
           "target" => target,
           "policy_id" => id,
           "trust" => "release",
           "publisher_thumbprint" => thumb,
           "timestamp_required" => true,
           "artifacts" => [
             %{"path" => path, "sha256" => hash, "size" => size, "embedded_signatures" => count}
           ]
         } = receipt,
         path,
         target,
         id,
         thumb,
         {size, hash}
       ) do
    map_size(receipt) == 7 and is_integer(count) and count in 1..128
  end

  defp release_receipt?(_, _, _, _, _, _), do: false

  defp pinned(path, expected) do
    with true <- SubCore.Host.NativeManifest.hash?(expected),
         {:ok, {_size, ^expected}} <- file_identity(path),
         do: :ok
  end

  defp file_identity(path) do
    with true <- is_binary(path) and Path.type(path) == :absolute,
         {:ok, %File.Stat{type: :regular, size: size}} when size in 1..134_217_728 <-
           File.lstat(path),
         hash <-
           File.stream!(path, [], 65_536)
           |> Enum.reduce(:crypto.hash_init(:sha256), &:crypto.hash_update(&2, &1))
           |> :crypto.hash_final()
           |> Base.encode16(case: :lower) do
      {:ok, {size, hash}}
    else
      _ -> {:error, :signature_tool_identity}
    end
  rescue
    _ -> {:error, :signature_tool_identity}
  end

  defp absolute_tool?(tool),
    do: is_binary(tool) and Path.type(tool) == :absolute and File.regular?(tool)

  defp development("sub-development", "development", thumb) do
    if System.get_env("SUB_DEV_SIGNING") == "required" and
         System.get_env("SUB_DEV_SIGN_THUMBPRINT") == thumb and match?({:win32, _}, :os.type()) do
      %{
        trust: "development",
        publisher_thumbprint: thumb,
        signtool: nil,
        powershell:
          Path.join(
            System.fetch_env!("SystemRoot"),
            "System32/WindowsPowerShell/v1.0/powershell.exe"
          )
      }
    end
  end

  defp development(_, _, _), do: nil
end
