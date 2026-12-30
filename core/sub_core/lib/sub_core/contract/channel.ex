defmodule SubCore.Contract.Channel do
  @moduledoc false
  def code(:stdout), do: 1
  def code(:stderr), do: 2
  def code(1), do: :stdout
  def code(2), do: :stderr
  def code(_), do: nil
end
