# Independent SP3 fixture encoder. Do not import the production codec.
defmodule Vectors do
  def encode(row) do
    read = fn name, byte, length ->
      raw = Map.get(row, name, String.duplicate(byte, length))
      data = Base.decode16!(raw, case: :mixed)
      ^length = byte_size(data)
      data
    end

    payload = Base.decode16!(row["payload_hex"], case: :mixed)

    Base.encode16(
      <<Map.get(row, "major", 3), row["kind"], row["role"], Map.get(row, "minor", 0),
        row["request"]::64, row["epoch"]::64, row["generation"]::64,
        read.("namespace_hex", "01", 16)::binary, read.("session_hex", "02", 16)::binary,
        read.("incarnation_hex", "03", 16)::binary, Map.get(row, "reserved", 0)::32,
        read.("context_hex", "01", 48)::binary, payload::binary>>,
      case: :lower
    )
  end
end

root = Path.expand("../native/tests/contracts", __DIR__)
raw = File.read!(Path.join(root, "frame_cases.json"))
%{"protocol" => [3, 0], "cases" => cases} = src = JSON.decode!(raw)
true = length(Enum.uniq_by(cases, & &1["id"])) == length(cases)

payloads = [
  {"ping", "{}"},
  {"credit", <<2, 42::64, 65536::32>>},
  {"output", <<2, 42::64, 0, 255>>},
  {"ack", <<2, 44::64>>}
]

golden =
  for {name, payload} <- payloads, into: %{} do
    role = if name == "ping", do: 0, else: 1

    {name,
     Vectors.encode(%{
       "kind" => src["transactions"]["kinds"][name],
       "role" => role,
       "request" => if(role == 0, do: 1, else: 7),
       "epoch" => 9,
       "generation" => role,
       "payload_hex" => Base.encode16(payload)
     })}
  end

frames =
  for row <- cases,
      do: Map.put(Map.take(row, ~w(id zero_bytes accept)), "hex", Vectors.encode(row))

expected =
  Map.merge(
    Map.take(src, ~w(protocol generation record transactions starts receipts)),
    %{
      "schema" => 2,
      "producer" => "scripts/generate_sp3_vectors.exs",
      "header_bytes" => 128,
      "inputs_sha256" => Base.encode16(:crypto.hash(:sha256, raw), case: :lower),
      "golden" => golden,
      "frames" => frames
    }
  )

path = Path.join(root, "frames.json")

case System.argv() do
  ["--check"] -> ^expected = JSON.decode!(File.read!(path))
  [] -> File.write!(path, JSON.encode!(expected) <> "\n")
end
