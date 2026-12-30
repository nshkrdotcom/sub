Code.require_file("qualification.exs", __DIR__)

case System.argv() do
  ["all"] ->
    SubBuild.Qualification.run(:full)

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

  _ ->
    raise "usage: elixir scripts/qualify.exs all [--routine]|sources|releases|assemble DESTINATION|remote CONSUMER"
end
