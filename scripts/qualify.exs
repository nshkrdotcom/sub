Code.require_file("qualification.exs", __DIR__)

case System.argv() do
  ["all" | args] ->
    {options,[],[]} = OptionParser.parse(args,strict: [routine: :boolean,package_artifacts: :string,package_results: :string])
    SubBuild.Qualification.run(if(Keyword.get(options,:routine,false),do: :routine,else: :full),options)

  ["sources"] ->
    SubBuild.Qualification.sources()

  ["releases"] ->
    SubBuild.Qualification.releases()

  ["assemble", destination] ->
    SubBuild.Qualification.assemble(destination)

  ["remote", consumer] ->
    SubBuild.Qualification.remote(consumer)

  _ ->
    raise "usage: elixir scripts/qualify.exs all --routine | all --package-artifacts ABS_CAPSULE/artifacts.json --package-results ABS_RESULTS/results.json | sources|releases|assemble DESTINATION|remote CONSUMER"
end
