Code.require_file("qualification.exs", __DIR__)

case System.argv() do
  ["sources"] -> SubBuild.Qualification.sources()
  ["releases"] -> SubBuild.Qualification.releases()
  _ -> raise "usage: elixir scripts/qualify.exs sources|releases"
end
