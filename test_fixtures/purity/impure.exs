defmodule ImpureExample do
  alias File, as: Store
  def persist(path, data), do: Store.write!(path, data)
  def clock, do: :erlang.monotonic_time()
  def dynamic(module, name), do: apply(module, name, [])
  def invoke(mod), do: mod.run()
  def captured, do: &:os.timestamp/0
  def notify(pid), do: send(pid, :done)
end
