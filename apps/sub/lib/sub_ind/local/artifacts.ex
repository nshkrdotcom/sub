defmodule SubInd.Local.Artifacts do
  @moduledoc false
  alias SubCore.Host.Artifact
  defdelegate target(), to: Artifact

  def executable do
    with {:ok, %{path: path}} <- verified(), do: {:ok, path}
  end

  def verified, do: Artifact.installed(:sub, "subd_ind")

  import SubCore.Host.Artifact, only: [integrity: 1]
  # No path supplied by an anchor or a public call can select an installation.
  def binding_for(namespace, access) do
    entries = Application.get_env(:sub, :independent_namespaces, [])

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
       )
       when mode in [:current, :retained] and is_binary(hash) and is_binary(version) do
    Regex.match?(~r/\A[0-9a-f]{64}\z/, hash) and
      Regex.match?(~r/\A[0-9A-Za-z.+-]{1,64}\z/, version) and
      absolute?(path) and absolute?(priv) and
      Path.basename(path) == Base.encode16(id, case: :lower) and
      package?(mode, priv, version) and
      audit_path?(entry, path)
  end

  defp valid_entry?(_), do: false

  defp package?(mode, priv, version) do
    mode == :retained or
      (priv == Path.expand(to_string(:code.priv_dir(:sub))) and
         version == to_string(Application.spec(:sub, :vsn)))
  end

  defp audit_path?(entry, path) do
    not Map.has_key?(entry, :audit_dir) or
      (absolute?(entry.audit_dir) and
         not String.starts_with?(path_key(entry.audit_dir) <> "/", path_key(path) <> "/"))
  end

  defp absolute?(s),
    do:
      is_binary(s) and not String.contains?(s, <<0>>) and Path.type(s) == :absolute and
        Path.expand(s) == s

  def for_namespace(namespace, access \\ :recover) do
    with {:ok, entry} <- binding_for(namespace, access),
         {:ok, receipt} <- Artifact.receipt(entry.priv, entry.package_version, "subd_ind"),
         true <- receipt["sha256"] == entry.sha256 || integrity(:namespace_binding),
         {:ok, selected} <- Artifact.verify(entry.priv, entry.package_version, "subd_ind") do
      if selected.sha256 == entry.sha256 do
        {:ok, Map.put(selected, :binding, entry)}
      else
        integrity(:namespace_binding)
      end
    end
  end
end
