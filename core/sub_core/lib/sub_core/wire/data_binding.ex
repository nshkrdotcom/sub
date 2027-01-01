defmodule SubCore.Wire.DataBinding do
  @moduledoc false
  @keys ~w(control_attachment_epoch data_binding_id data_generation endpoint host_id incarnation namespace_id protocol remaining_ms role session_id)
  @u64 18_446_744_073_709_551_615
  def offer(handle, epoch, value, now, original_end) when is_map(value) do
    remote? = handle.mode in [:remote_direct, :remote_independent]
    keys = if remote?, do: Enum.sort(["pair_id" | @keys]), else: @keys

    with true <- Enum.sort(Map.keys(value)) == keys,
         true <- not remote? or pair_id?(value["pair_id"]),
         true <- value["host_id"] == handle.host,
         true <-
           value["namespace_id"] == hex(handle.namespace) and
             value["session_id"] == hex(handle.id) and
             value["incarnation"] == hex(handle.incarnation),
         true <- value["control_attachment_epoch"] == epoch and epoch in 1..@u64,
         generation when is_integer(generation) and generation in 1..@u64 <-
           value["data_generation"],
         binding when is_binary(binding) <- value["data_binding_id"],
         true <-
           Regex.match?(~r/\A[0-9a-f]{64}\z/, binding) and binding != String.duplicate("0", 64),
         true <- value["role"] == "data" and value["protocol"] == [3, 0],
         remaining when is_integer(remaining) and remaining in 1..10_000 <- value["remaining_ms"],
         endpoint when is_binary(endpoint) and byte_size(endpoint) in 1..4096 <- value["endpoint"],
         true <- String.valid?(endpoint) and not String.contains?(endpoint, <<0>>),
         deadline = min(original_end, now + remaining),
         true <- now < deadline do
      {:ok,
       %{
         offer: value,
         deadline: deadline,
         subject: SubCore.Wire.Frame.subject(handle, :data, generation),
         token:
           {handle.host, handle.namespace, handle.id, handle.incarnation, epoch, generation,
            binding}
       }}
    else
      _ -> {:error, :invalid_data_offer}
    end
  end

  def offer(_, _, _, _, _), do: {:error, :invalid_data_offer}
  def hello(binding), do: Map.drop(binding.offer, ["endpoint", "remaining_ms", "pair_id"])
  def ready?(binding, value), do: value == Map.put(hello(binding), "ready", true)

  def unbind(%{token: {_, _, _, _, _, generation, id}}),
    do: %{data_generation: generation, data_binding_id: id}

  defp pair_id?(value),
    do:
      is_binary(value) and Regex.match?(~r/\A[0-9a-f]{64}\z/, value) and
        value != String.duplicate("0", 64)

  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
end
