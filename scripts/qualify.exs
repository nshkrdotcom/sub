Code.require_file("qualification.exs", __DIR__)
Code.require_file("../build_support/operation.exs", __DIR__)

SubBuild.Operation.run!("qualify",fn ->
  true = SubBuild.Qualification.Command.Lane.snapshot() == %{capacity: 32,outstanding: 0,fenced: false,obligations: []}
  :ok
end,fn ->
case System.argv() do
  ["all" | args] when args != ["--routine"] ->
    {opts, [], []} = OptionParser.parse(args, strict: [package_artifacts: [:string, :keep], package_results: [:string, :keep]])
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
    raise "usage: elixir scripts/qualify.exs all --routine|all --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS|packages prepare ABS_INPUTS ABS_OUTPUT ABS_CAPSULE|sources|releases|assemble DESTINATION|remote CONSUMER"
end
end)
