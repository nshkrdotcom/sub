Code.require_file("qualification.exs", __DIR__)

case System.argv() do
  ["all", "--platform"] ->
    SubBuild.Qualification.run(:platform)

  ["all" | args] when args != ["--routine"] ->
    {opts, [], []} =
      OptionParser.parse(args,
        strict: [package_artifacts: [:string, :keep], package_results: [:string, :keep]]
      )

    true = Enum.sort(Keyword.keys(opts)) == [:package_artifacts, :package_results]
    for key <- [:package_artifacts, :package_results], do: Keyword.fetch!(opts, key)
    SubBuild.Qualification.run(:full, opts)

  ["all", "--routine"] ->
    SubBuild.Qualification.run(:routine)

  ["sources"] ->
    SubBuild.Qualification.sources()

  ["releases"] ->
    SubBuild.Qualification.releases()

  ["assemble", destination] ->
    SubBuild.Qualification.assemble(destination)

  ["remote", consumer] ->
    SubBuild.Qualification.remote(consumer)

  ["packages", "prepare", inputs, output, capsule] ->
    SubBuild.Qualification.packages_prepare(inputs, output, capsule)

  _ ->
    raise "usage: elixir scripts/qualify.exs all --routine|all --platform|all --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS|packages prepare ABS_INPUTS ABS_OUTPUT ABS_CAPSULE|sources|releases|assemble DESTINATION|remote CONSUMER"
end
