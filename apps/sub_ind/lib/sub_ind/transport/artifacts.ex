defmodule SubInd.Transport.Artifacts do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubCore.Artifact
  defdelegate target(), to: Artifact

  def executable do
    with {:ok, %{path: path}} <- verified(), do: {:ok, path}
  end

  # Return the selected path and its digest from the same bounded verification.
  def verified do
    started = System.monotonic_time()
    result = verified_executable(:code.priv_dir(:sub_ind))

    outcome =
      case result do
        {:ok, _} -> :ok
        {:error, %Error{code: code}} -> code
      end

    target_name =
      case target() do
        {:ok, name} -> name
        _ -> :unsupported
      end

    :telemetry.execute(
      [:sub_ind, :artifact, :verify],
      %{duration: System.monotonic_time() - started},
      %{target: target_name, outcome: outcome}
    )

    result
  end

  import SubCore.Artifact, only: [integrity: 1]
  # No path supplied by an anchor or a public call can select an installation.
  def binding_for(namespace, access) do
    entries = Application.get_env(:sub_ind, :independent_namespaces, [])

    with true <- is_list(entries) and length(entries) in 1..256,
         true <- Enum.all?(entries, &valid_entry?/1),
         true <- Enum.uniq_by(entries, & &1.id) == entries,
         true <- Enum.uniq_by(entries, &path_key(&1.path)) == entries,
         %{} = entry <- Enum.find(entries, &(&1.id == namespace)),
         true <- entry.mode == :current or access == :recover do
      {:ok, entry}
    else
      _ -> integrity(:namespace_binding)
    end
  rescue
    _ -> integrity(:namespace_binding)
  end

  defp path_key(path) do
    if match?({:win32, _}, :os.type()), do: String.downcase(path), else: path
  end

  defp valid_entry?(
         %{
           id: <<_::128>> = id,
           path: path,
           priv: priv,
           package_version: version,
           sha256: hash,
           mode: mode
         } = entry
       ) do
    mode in [:current, :retained] and is_binary(hash) and Regex.match?(~r/\A[0-9a-f]{64}\z/, hash) and
      is_binary(version) and Regex.match?(~r/\A[0-9A-Za-z.+-]{1,64}\z/, version) and
      absolute?(path) and absolute?(priv) and
      Path.basename(path) == Base.encode16(id, case: :lower) and
      (mode == :retained or
         (priv == Path.expand(to_string(:code.priv_dir(:sub_ind))) and
            version == to_string(Application.spec(:sub_ind, :vsn)))) and
      (not Map.has_key?(entry, :audit_dir) or
         (absolute?(entry.audit_dir) and
            not String.starts_with?(path_key(entry.audit_dir) <> "/", path_key(path) <> "/")))
  end

  defp valid_entry?(_), do: false

  defp absolute?(s),
    do:
      is_binary(s) and not String.contains?(s, <<0>>) and Path.type(s) == :absolute and
        Path.expand(s) == s

  def for_namespace(namespace, access \\ :recover) do
    with {:ok, entry} <- binding_for(namespace, access),
         {:ok, selected} <- verified_executable(entry.priv, entry.package_version) do
      if selected.sha256 == entry.sha256 do
        {:ok, Map.put(selected, :binding, entry)}
      else
        integrity(:namespace_binding)
      end
    end
  end

  defp verified_executable(priv),
    do: verified_executable(to_string(priv), to_string(Application.spec(:sub_ind, :vsn)))

  defp verified_executable(dir, version), do: Artifact.verify(dir, version, "subd_ind")
end
