defmodule SubCore.Wire.Codec do
  @moduledoc false
  @max 245_760
  def encode(value) do
    try do
      binary = JSON.encode!(value)

      case decode(binary) do
        {:ok, _} -> {:ok, binary}
        error -> error
      end
    rescue
      _ -> {:error, :invalid_json}
    end
  end

  def decode(binary) when is_binary(binary) and byte_size(binary) <= @max, do: parse(binary, 16)
  def decode(_), do: {:error, :invalid_json}

  def agent(binary) when is_binary(binary) and byte_size(binary) <= 524_288 do
    with {:ok, v} <- parse(binary, 32),
         true <- nodes(v) <= 16_384,
         do: {:ok, v},
         else: (_ -> {:error, :invalid_json})
  end

  def agent(_), do: {:error, :invalid_json}
  defp nodes(v) when is_map(v), do: nodes(Map.values(v))
  defp nodes(v) when is_list(v), do: Enum.reduce(v, 1, &(nodes(&1) + &2))
  defp nodes(_), do: 1

  defp parse(binary, max_depth) do
    decoders = [
      object_start: fn old -> {depth(old) + 1, %{}} |> limit_depth(max_depth) end,
      object_push: fn k, v, {d, map} ->
        if map_size(map) >= 128 or Map.has_key?(map, k), do: throw(:invalid_json)
        {d, Map.put(map, k, v)}
      end,
      object_finish: fn {_d, map}, old -> {map, old} end,
      array_start: fn old -> {depth(old) + 1, 0, []} |> limit_depth(max_depth) end,
      array_push: fn v, {d, n, list} ->
        if n >= 4096, do: throw(:invalid_json)
        {d, n + 1, [v | list]}
      end,
      array_finish: fn {_d, _n, list}, old -> {Enum.reverse(list), old} end,
      integer: fn raw ->
        if byte_size(raw) > 20, do: throw(:invalid_json)
        n = String.to_integer(raw)

        if n in -9_223_372_036_854_775_808..18_446_744_073_709_551_615,
          do: n,
          else: throw(:invalid_json)
      end,
      float: fn _ -> throw(:invalid_json) end
    ]

    case JSON.decode(binary, :root, decoders) do
      {value, :root, <<>>} -> {:ok, value}
      _ -> {:error, :invalid_json}
    end
  rescue
    _ -> {:error, :invalid_json}
  catch
    :invalid_json -> {:error, :invalid_json}
  end

  defp depth(:root), do: 0
  defp depth(v), do: elem(v, 0)

  defp limit_depth(v, max_depth) do
    if elem(v, 0) > max_depth, do: throw(:invalid_json), else: v
  end
end
