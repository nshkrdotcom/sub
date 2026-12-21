defmodule SubInd.Transport.Management do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Transport.Artifacts

  # Same byte ceiling as bootstrap/management.rs, including the response envelope.
  @list_bytes 1024 + 256 * (256 + 1)
  def manage(<<_::128>> = namespace, action) do
    deadline = System.monotonic_time(:millisecond) + 30_000

    with {:ok, %{path: exe, sha256: digest, binding: binding}} <-
           Artifacts.for_namespace(namespace),
         {:ok, args} <- arguments(action, binding),
         ns = hex(namespace),
         left when left > 0 <- deadline - System.monotonic_time(:millisecond),
         {:ok, raw} <-
           SubCore.NativeCommand.run(exe, ["independent-manage", binding.path, ns | args], left,
             max_bytes: if(action == :list, do: @list_bytes, else: 8192)
           ),
         {:ok, %{"namespace" => ^ns, "schema" => 1, "artifact" => ^digest, "body" => body}} <-
           JSON.decode(raw) do
      decode(action, body)
    else
      {:error, %Error{}} = error -> error
      _ -> failure(action)
    end
  end

  def manage(_, _), do: invalid()

  defp arguments(action, _) when action in [:list, :admission],
    do: {:ok, [Atom.to_string(action)]}

  defp arguments({action, <<_::128>> = id}, _) when action in [:inspect, :resume],
    do: {:ok, [Atom.to_string(action), hex(id)]}

  defp arguments({:reclaim, <<_::128>> = sid, <<_::128>> = inc, <<_::128>> = op, reason}, %{
         audit_dir: dir
       })
       when is_binary(reason) and byte_size(reason) in 1..256 do
    if String.valid?(reason) and not String.contains?(reason, <<0>>),
      do: {:ok, ["reclaim", hex(sid), hex(inc), dir, hex(op), reason]},
      else: invalid()
  end

  defp arguments(_, _), do: invalid()

  defp decode(action, %{
         "ok" =>
           %{
             "generation" => generation,
             "rows" => rows,
             "count" => count,
             "capacity" => %{"records" => total},
             "deleting" => deleting
           } = result
       }) do
    with true <- is_list(rows) and length(rows) == count and count in 0..256,
         true <- total in 0..256 and deleting in 0..total,
         true <- valid_id?(generation) and Enum.all?(rows, &valid_row?/1),
         true <- Enum.uniq_by(rows, & &1["session"]) == rows do
      case action do
        :list when count + deleting == total ->
          {:ok, result}

        :admission when count == 0 ->
          {:ok, result}

        {:inspect, id} when count == 1 ->
          if hd(rows)["session"] == hex(id), do: {:ok, result}, else: failure(action)

        _ ->
          failure(action)
      end
    else
      _ -> failure(action)
    end
  end

  defp decode({:resume, inc} = action, %{"ok" => %{"generation" => gen}}) do
    if gen == hex(inc), do: {:ok, inc}, else: failure(action)
  end

  defp decode({:reclaim, _, _, _, _}, %{
         "ok" =>
           %{
             "disposition" => d,
             "resident_held" => held,
             "record_held" => true,
             "observed_at" => time
           } = r
       })
       when d in ["settled", "never_started"] and is_boolean(held) and is_integer(time),
       do: {:ok, r}

  defp decode(_, %{"error" => "busy"}), do: {:error, Error.new(:namespace_busy, :recover, :safe)}
  defp decode(_, %{"error" => "conflict"}), do: {:error, Error.new(:capacity_conflict, :recover)}

  defp decode({:inspect, _}, %{"error" => "not_found"}),
    do: {:error, Error.new(:not_found, :recover)}

  defp decode(action, _), do: failure(action)

  defp valid_row?(
         %{
           "session" => id,
           "incarnation" => inc,
           "scope" => scope,
           "phase" => phase,
           "locked" => locked,
           "bytes" => bytes
         } = row
       ),
       do:
         map_size(row) == 6 and valid_id?(id) and valid_id?(inc) and
           scope in ~w(root group strong) and
           phase in ~w(reserved prepared sealed never_started settled) and is_boolean(locked) and
           bytes in 0..67_108_864

  defp valid_row?(_), do: false
  defp valid_id?(id), do: is_binary(id) and Regex.match?(~r/\A[0-9a-f]{32}\z/, id)
  defp hex(id), do: Base.encode16(id, case: :lower)
  defp invalid, do: {:error, Error.new(:invalid_spec, :validation)}

  defp failure({:reclaim, _, _, _, _}),
    do: {:error, Error.new(:outcome_unknown, :recover, :reconcile)}

  defp failure(_), do: {:error, Error.new(:namespace_unverifiable, :recover, :reconcile)}
end
