defmodule SubInd.Channel do
  @moduledoc "Caller-owned channel binding over the shared pure correlation policy."
  alias SubCore.Channel, as: Policy
  def containment, do: Policy.containment(:os.type())
  def environment(profile), do: Policy.environment(profile, System.get_env("SystemRoot"))

  def bind(handle, provider) do
    with {:ok, ref} <- provider.bind(handle), do: {:ok, Policy.new(self(), ref, provider)}
  end

  def submit(state, command, at, trace \\ nil) do
    with {:ok, lane, tag} <- Policy.prepare(state, command, self()) do
      case state.provider.submit(state.ref, command, deadline: at, trace: trace) do
        {:ok, ticket} -> {:ok, Policy.submitted(state, lane, tag, ticket)}
        {:error, %{code: :stale_attachment}} -> retire_loss(state, Policy.lost(state))
        {:error, reason} -> {:error, reason}
      end
    end
  end

  def receive_reply(state, message),
    do: retire_loss(state, Policy.receive_reply(state, message, self()))

  def handle_down(state, message),
    do: retire_loss(state, Policy.handle_down(state, message, self()))

  def unbind(state) do
    if Policy.owned?(state, self()) do
      if state.ref, do: state.provider.unbind(state.ref)
      :ok
    else
      {:error, :unavailable}
    end
  end

  defp retire_loss(state, {:lost, _, _} = result) do
    unbind(state)
    result
  end

  defp retire_loss(_, result), do: result
end
