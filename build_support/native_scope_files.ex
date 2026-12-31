defmodule Sub.BuildNativeScope.Files do
  @moduledoc false

  def read(path, maximum) do
    true = is_binary(path) and Path.type(path) == :absolute
    %{type: :regular, size: size} = File.lstat!(path)
    true = size in 0..maximum
    data = File.open!(path, [:read, :binary], fn io ->
      case IO.binread(io, maximum + 1) do :eof -> ""; bytes -> bytes end
    end)
    true = is_binary(data) and byte_size(data) == size
    data
  end

  def json(bytes) do
    {value, _, ""} = :json.decode(bytes, nil, %{null: nil, object_start: fn _ -> %{} end,
      object_push: fn key, value, acc -> false = Map.has_key?(acc, key); Map.put(acc, key, value) end,
      object_finish: fn object, acc -> {object, acc} end})
    value
  end

  def keys!(value, keys), do: true = is_map(value) and Enum.sort(Map.keys(value)) == Enum.sort(keys)
  def digest?(value), do: is_binary(value) and Regex.match?(~r/\A[0-9a-f]{64}\z/, value)
  def sha(bytes), do: :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower)
  def fail(message), do: raise(ArgumentError, message)

  def checked_root!(path) do
    true = is_binary(path) and Path.type(path) == :absolute
    path = Path.expand(path)
    Enum.reduce(Path.split(path), "", fn part, parent ->
      current = if parent == "", do: part, else: Path.join(parent, part)
      true = File.lstat!(current).type == :directory
      current
    end)
    path
  end
end
