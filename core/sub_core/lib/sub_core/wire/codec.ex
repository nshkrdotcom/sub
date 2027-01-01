defmodule SubCore.Wire.Codec do
  @moduledoc false
  @max 245_760
  @nodes 16_384
  def encode(value) do
    {_nodes, _bytes} = preflight(value, 0, 0, 0)
    binary = JSON.encode!(value)
    if byte_size(binary) <= @max, do: {:ok, binary}, else: {:error, :invalid_json}
  rescue
    _ -> {:error, :invalid_json}
  catch
    :invalid_json -> {:error, :invalid_json}
  end

  def decode(binary) when is_binary(binary) and byte_size(binary) <= @max, do: parse(binary, 16)
  def decode(_), do: {:error, :invalid_json}

  def parse(binary, max_depth) do
    decoders = [
      object_start: fn old ->
        {depth(old) + 1, increment(count(old)), %{}} |> limit_depth(max_depth)
      end,
      object_push: fn k, v, {d, n, map} ->
        if map_size(map) >= 128 or Map.has_key?(map, k), do: throw(:invalid_json)
        {d, scalar_count(v, n), Map.put(map, k, v)}
      end,
      object_finish: fn {_d, n, map}, old -> {map, counted(old, n)} end,
      array_start: fn old ->
        {depth(old) + 1, increment(count(old)), 0, []} |> limit_depth(max_depth)
      end,
      array_push: fn v, {d, nodes, size, list} ->
        if size >= 4096, do: throw(:invalid_json)
        {d, scalar_count(v, nodes), size + 1, [v | list]}
      end,
      array_finish: fn {_d, n, _size, list}, old -> {Enum.reverse(list), counted(old, n)} end,
      integer: fn raw ->
        if byte_size(raw) > 20, do: throw(:invalid_json)
        n = String.to_integer(raw)

        if n in -9_223_372_036_854_775_808..18_446_744_073_709_551_615,
          do: n,
          else: throw(:invalid_json)
      end,
      float: fn _ -> throw(:invalid_json) end
    ]

    case JSON.decode(binary, {:root, 0}, decoders) do
      {value, {:root, _}, <<>>} -> {:ok, value}
      _ -> {:error, :invalid_json}
    end
  rescue
    _ -> {:error, :invalid_json}
  catch
    :invalid_json -> {:error, :invalid_json}
  end

  defp depth({:root, _}), do: 0
  defp depth(v), do: elem(v, 0)
  defp count(v), do: elem(v, 1)
  defp counted(v, n), do: put_elem(v, 1, n)
  defp scalar_count(v, n) when is_map(v) or is_list(v), do: n
  defp scalar_count(_, n), do: increment(n)
  defp increment(n) when n < @nodes, do: n + 1
  defp increment(_), do: throw(:invalid_json)

  defp limit_depth(v, max_depth) do
    if elem(v, 0) > max_depth, do: throw(:invalid_json), else: v
  end

  # Measure every container/value and exact JSON string escaping before
  # encoding. Counting keys separately would change the native grammar; keys
  # instead have the same 128-per-object bound and consume encoded bytes.
  defp preflight(value, depth, nodes, bytes) when depth <= 16 do
    nodes = increment(nodes)

    case value do
      map when is_map(map) and not is_struct(map) and map_size(map) <= 128 and depth < 16 ->
        {nodes, bytes, _} =
          Enum.reduce(map, {nodes, add(bytes, 2), MapSet.new()}, fn {key, item}, {n, b, seen} ->
            key = key_text(key)
            if MapSet.member?(seen, key), do: throw(:invalid_json)
            b = add(b, string_bytes(key) + 1 + if(MapSet.size(seen) == 0, do: 0, else: 1))
            {n, b} = preflight(item, depth + 1, n, b)
            {n, b, MapSet.put(seen, key)}
          end)

        {nodes, bytes}

      list when is_list(list) and depth < 16 ->
        {nodes, bytes, _} =
          Enum.reduce(list, {nodes, add(bytes, 2), 0}, fn item, {n, b, size} ->
            if size >= 4096, do: throw(:invalid_json)
            {n, b} = preflight(item, depth + 1, n, add(b, if(size == 0, do: 0, else: 1)))
            {n, b, size + 1}
          end)

        {nodes, bytes}

      text when is_binary(text) ->
        {nodes, add(bytes, string_bytes(text))}

      true ->
        {nodes, add(bytes, 4)}

      false ->
        {nodes, add(bytes, 5)}

      nil ->
        {nodes, add(bytes, 4)}

      n when is_integer(n) and n in -9_223_372_036_854_775_808..18_446_744_073_709_551_615 ->
        {nodes, add(bytes, byte_size(Integer.to_string(n)))}

      atom when is_atom(atom) ->
        {nodes, add(bytes, string_bytes(Atom.to_string(atom)))}

      _ ->
        throw(:invalid_json)
    end
  end

  defp preflight(_, _, _, _), do: throw(:invalid_json)
  defp key_text(key) when is_binary(key), do: key
  defp key_text(key) when is_atom(key), do: Atom.to_string(key)
  defp key_text(_), do: throw(:invalid_json)
  defp add(n, increment) when increment <= @max - n, do: n + increment
  defp add(_, _), do: throw(:invalid_json)

  defp string_bytes(text) do
    unless String.valid?(text), do: throw(:invalid_json)
    escaped_bytes(text, 2)
  end

  defp escaped_bytes(<<>>, n), do: n

  defp escaped_bytes(<<c, rest::binary>>, n) when c in [34, 92, 8, 9, 10, 12, 13],
    do: escaped_bytes(rest, add(n, 2))

  defp escaped_bytes(<<c, rest::binary>>, n) when c < 32,
    do: escaped_bytes(rest, add(n, 6))

  defp escaped_bytes(<<_, rest::binary>>, n), do: escaped_bytes(rest, add(n, 1))
end
