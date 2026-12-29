defmodule Mix.Tasks.Compile.SubNative do
  @moduledoc false
  use Mix.Task.Compiler
  use Boundary, classify_to: Sub.Mix

  @support Path.join(Keyword.fetch!(Mix.Project.config(), :sub_source_root), "build_support")
  @external_resource Path.join(@support, "native.exs")
  @external_resource Path.join(@support, "prerequisites.exs")

  defmodule Prerequisites do
    @moduledoc false
    use Boundary, classify_to: Sub.Mix

    @source Path.join(
              Keyword.fetch!(Mix.Project.config(), :sub_source_root),
              "build_support/prerequisites.exs"
            )
    @external_resource @source
    {body, _binding} = Code.eval_file(@source)
    Code.eval_quoted(body, [], __ENV__)
  end

  defmodule Native do
    @moduledoc false
    use Boundary, classify_to: Sub.Mix
    @product :sub
    @prerequisites Mix.Tasks.Compile.SubNative.Prerequisites
    @source Path.join(
              Keyword.fetch!(Mix.Project.config(), :sub_source_root),
              "build_support/native.exs"
            )
    @external_resource @source
    {body, _binding} = Code.eval_file(@source)
    Code.eval_quoted(body, [], __ENV__)
  end

  @impl true
  def run(_args), do: Native.compile()
  @impl true
  def manifests, do: Native.manifests()
  @impl true
  def clean, do: Native.clean()
end
