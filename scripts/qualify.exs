Code.require_file("qualification.exs", __DIR__)

case System.argv() do
  ["all"] ->
    SubBuild.Qualification.all()

  ["sources"] ->
    SubBuild.Qualification.sources()

  ["releases"] ->
    SubBuild.Qualification.releases()

  ["assemble", destination] ->
    SubBuild.Qualification.assemble(destination)

  ["remote", consumer] ->
    SubBuild.Qualification.remote(consumer)

  _ ->
    raise "usage: elixir scripts/qualify.exs all|sources|releases|assemble DESTINATION|remote CONSUMER"
end
