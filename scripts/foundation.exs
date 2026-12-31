Code.require_file("../build_support/foundation.exs", __DIR__)
{options, rest, invalid} = OptionParser.parse(System.argv(), strict: [case: [:string, :keep],
  host: [:string, :keep], output: [:string, :keep], prepare_host: [:string, :keep]])
if rest != [] or invalid != [] or length(options) != length(Enum.uniq_by(options, &elem(&1, 0))),
  do: raise(ArgumentError, "unknown or duplicate foundation arguments")
result = case Keyword.keys(options) |> Enum.sort() do
  [:output, :prepare_host] -> SubBuild.Foundation.prepare!(options[:prepare_host], options[:output])
  [:case, :host, :output] -> SubBuild.Foundation.run!(options[:case], options[:host], options[:output])
  _ -> raise ArgumentError, "use --prepare-host ABS_CONFIG --output ABS_HOST, or --case Q-02|Q-05|Q-09|Q-32 --host ABS_HOST --output ABS_RESULT"
end
IO.puts(JSON.encode!(result))
