defmodule Sub.Contract.Channel do
  @moduledoc false
  def code(:stdout), do: 1
  def code(:stderr), do: 2
  def code(:terminal), do: 3
  def code(1), do: :stdout
  def code(2), do: :stderr
  def code(3), do: :terminal
  def code(_), do: nil
end
