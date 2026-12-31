# Fixed source-owned entrypoint used by the cross-repository Foundation runner.
# The Python owner persists creation intent before each bounded tool command.
{options, [], []} = OptionParser.parse(System.argv(),
  strict: [case: :string, host: :string, output: :string])
for key <- [:case, :host, :output], do: Keyword.fetch!(options, key)
host = options |> Keyword.fetch!(:host) |> File.read!() |> JSON.decode!()
python = get_in(host, ["tools", "python", "path"])
unless is_binary(python) and Path.type(python) == :absolute, do: raise("pinned Python executable required")
source = Path.join(__DIR__, "foundation/runner.py")
{_, status} = System.cmd(python, ["-I", "-B", source, "--case", options[:case],
  "--host", options[:host], "--output", options[:output]], into: IO.stream(:stdio, :line))
if status != 0, do: System.halt(status)
