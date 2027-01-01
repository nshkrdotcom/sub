defmodule SubIndRemote.Plan do
  @moduledoc false
  alias SubCore.Parameters
  alias SubCore.Wire.Codec
  alias SubInd.Contract.RecoveryAnchor
  # The exact raw intent remains authoritative. A matching peer-supplied
  # digest alone does not prove the peer honored requested stream or lease policy.
  def remote_matches?(anchor, raw, opts, args) do
    with true <- RecoveryAnchor.matches?(anchor, raw),
         {:ok, value} <- Codec.decode(raw),
         true <- map_size(value) == 19,
         {:ok, output} <- Parameters.pipe_output(opts),
         true <- value["stdin"] == Atom.to_string(Keyword.get(opts, :stdin, :pipe)),
         true <- value["stdout"] == Atom.to_string(Keyword.get(opts, :stdout, :capture)),
         true <- value["stderr"] == Atom.to_string(Keyword.get(opts, :stderr, :capture)),
         true <- value["args"] == args,
         true <- value["bootstrap"] == bootstrap(opts[:bootstrap]),
         true <- value["containment"] == Atom.to_string(opts[:containment]),
         true <- value["deadline_ms"] == finite(opts[:deadline_ms]),
         true <- value["drain_timeout_ms"] == opts[:drain_timeout_ms],
         true <- value["output_bytes"] == output.bytes and anchor.bytes == output.bytes,
         true <- value["overflow"] == Atom.to_string(output.overflow),
         true <- value["retention_ms"] == output.retention_ms,
         true <- value["lease_ms"] == opts[:lease_ms] and anchor.lease_ms == opts[:lease_ms],
         true <-
           value["detach_policy"] == Atom.to_string(Keyword.get(opts, :detach_policy, :retain)),
         true <- is_nil(value["idle_timeout_ms"]) and value["cancel_plan"] == [["kill", 0]],
         true <-
           value["required_capabilities"] ==
             required(Keyword.get(opts, :required_capabilities, [])),
         context = %{
           lifetime: :independent,
           id: nil,
           cwd: value["cwd"],
           env: %{},
           windows: value["containment"] == "strong",
           transport: :port
         },
         # Reuse the canonical local syntax checks with explicit host facts;
         # profile authorization remains the authenticated execution host's job.
         :ok <- SubInd.Core.Plan.validate_intent(anchor, raw, context, :profile) do
      true
    else
      _ -> false
    end
  rescue
    _ -> false
  end

  def remote_options(opts) do
    {:ok, output} = Parameters.pipe_output(opts)

    options =
      opts
      |> Keyword.drop([:session_id, :operation_id, :trace, :claim_ms, :stdin])
      |> Map.new()
      |> Map.put(:output, output)
      |> Map.put_new(:detach_policy, :retain)
      |> Map.put_new(:lease_ms, nil)
      |> Map.put_new(:stdout, :capture)
      |> Map.put_new(:stderr, :capture)
      |> Map.put(:bootstrap, bootstrap(opts[:bootstrap]))
      |> Map.put(:required_capabilities, required(Keyword.get(opts, :required_capabilities, [])))

    if Keyword.get(opts, :stdin, :pipe) == :closed,
      do: Map.put(options, :stdin, :closed),
      else: options
  end

  defp finite(:infinity), do: nil
  defp finite(value), do: value
  defp bootstrap(nil), do: nil
  defp bootstrap(bytes), do: %{"bytes_hex" => Base.encode16(bytes, case: :lower)}

  defp required(entries),
    do:
      Enum.map(entries, fn
        {key, value} ->
          [
            Atom.to_string(key),
            if(is_atom(value) and value not in [true, false, nil],
              do: Atom.to_string(value),
              else: value
            )
          ]

        key ->
          [Atom.to_string(key), true]
      end)
end
