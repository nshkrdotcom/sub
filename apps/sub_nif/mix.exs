defmodule SubNif.MixProject do
  use Mix.Project
  def project do
    [app: :sub_nif, version: "0.1.0", elixir: ">= 1.20.0", deps: [{:sub, path: "../sub"}], description: "Reserved companion package for a future native transport", source_url: "https://github.com/nshkrdotcom/sub"]
  end
  def application, do: []
end
