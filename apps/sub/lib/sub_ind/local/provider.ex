defmodule SubInd.Local.Provider do
  @moduledoc false
  @behaviour SubInd.Provider
  alias SubCore.Contract.Error
  alias SubInd.Local.{Artifacts, Independent, Management, Plan}

  @impl true
  def matches?(_, anchor), do: anchor.profile_id == "local-explicit"

  @impl true
  def valid_plan?(_, path, args, opts, common) do
    is_binary(path) and is_list(args) and
      Keyword.keys(opts) -- (common ++ SubCore.Parameters.keys()) == []
  end

  @impl true
  def platform do
    case :os.type() do
      {:win32, _} -> "windows"
      {:unix, :linux} -> "linux"
      _ -> nil
    end
  end

  @impl true
  def execute(c, {:plan, ns, exe, args}, opts, at) do
    with {:ok, %{path: path}} <- Artifacts.binding_for(ns, :current) do
      Plan.plan(
        path,
        exe,
        args,
        Keyword.drop(opts, [:operation_id, :claim_ms, :trace]),
        opts[:operation_id],
        Keyword.get(opts, :claim_ms, 10_000),
        c.host,
        at
      )
    end
  end

  def execute(_, {:prepare, anchor, raw}, _, at) do
    with :ok <- Plan.validate_local(anchor, raw), do: Independent.prepare(anchor, at)
  end

  def execute(c, {:capabilities, ns}, _, at) do
    with {:ok, %{sha256: digest}} <- Artifacts.binding_for(ns, :recover),
         {:ok, %{"generation" => generation}} <- Management.manage(c.host, ns, :admission, at) do
      {:ok,
       %{
         "host_id" => c.host,
         "namespace_id" => hex(ns),
         "generation" => generation,
         "sp_major" => 3,
         "recoverable" => true,
         "native_artifacts" => [digest],
         "max_frame_bytes" => SubCore.Wire.Frame.packet_limit(),
         "containment_available" =>
           if(match?({:win32, _}, :os.type()), do: ["strong"], else: ["root", "group"]),
         "limits" => %{
           "resident" => 32,
           "records" => 256,
           "retained_bytes" => 2_147_483_648,
           "relay_slots" => 0
         }
       }}
    end
  end

  def execute(c, {:retire_namespace, ns, generation}, opts, at) do
    with {:ok, %{path: dir, audit_dir: audit}} <- Artifacts.binding_for(ns, :current),
         {:ok, next} <- Independent.retire(dir, generation, audit, opts[:operation_id], at) do
      {:ok,
       %{
         "host_id" => c.host,
         "namespace_id" => hex(ns),
         "generation" => generation,
         "operation_id" => hex(opts[:operation_id]),
         "successor_generation" => hex(next)
       }}
    else
      {:error, _} = error -> error
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  def execute(c, command, opts, at) do
    {namespace, action} =
      case command do
        {:reclaim, ns, sid, generation} ->
          {ns, {:reclaim, sid, generation, opts[:operation_id], opts[:reason]}}

        {:resume_maintenance, ns, generation} ->
          {ns, {:resume, generation}}

        {:inspect, ns, id} ->
          {ns, {:inspect, id}}

        {action, ns} ->
          {ns, action}
      end

    Management.manage(c.host, namespace, action, at)
  end

  @impl true
  defdelegate connect(anchor, claim, at, progress, owner), to: Independent

  @impl true
  def open_data(anchor, offer, owner, grant, deadline) do
    artifact_result =
      if match?({:win32, _}, :os.type()) do
        Artifacts.for_namespace(anchor.handle.namespace, :recover)
      else
        with {:ok, entry} <- Artifacts.binding_for(anchor.handle.namespace, :recover) do
          {:ok, %{sha256: entry.sha256}}
        end
      end

    with {:ok, artifact} <- artifact_result,
         true <- artifact.sha256 == anchor.artifact and offer.deadline == deadline do
      SubCore.Effects.DataLane.start(SubCore.Host.DataTransport, %{
        owner: owner,
        grant: grant.id,
        binding: offer,
        observer: grant.observer,
        trace: grant.trace,
        artifact: artifact
      })
    else
      {:error, _} = error -> error
      _ -> {:error, Error.new(:artifact_integrity, :data)}
    end
  end

  @impl true
  def close_data(%{actor: actor, grant: grant}), do: SubCore.Effects.DataLane.retire(actor, grant)

  defp hex(value), do: Base.encode16(value, case: :lower)
end
