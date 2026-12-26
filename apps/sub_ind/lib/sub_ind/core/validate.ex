defmodule SubInd.Core.Validate do
  @moduledoc false
  alias SubCore.Contract.Error
  alias SubInd.Contract.SpawnSpec

  alias SubCore.Parameters
  import SubCore.Parameters, only: [compact: 1]

  def validate(executable, args, opts, ctx) do
    with {:ok, spec, digest, _} <- encode_spec(executable, args, opts, ctx),
         do: {:ok, spec, digest}
  end

  def encode_spec(executable, args, opts, ctx) do
    keys = Parameters.keys()

    with true <- Keyword.keyword?(opts) and length(opts) <= length(keys),
         true <- Enum.uniq(Keyword.keys(opts)) == Keyword.keys(opts),
         true <- Enum.all?(Keyword.keys(opts), &(&1 in keys)),
         {:ok, native, digest, encoded} <- Parameters.native(executable, args, opts, ctx),
         true <-
           independent_policy?(
             opts,
             native.deadline_ms,
             %{overflow: native.overflow, retention_ms: native.retention_ms},
             native,
             native.required_capabilities
           ) do
      {:ok, %SpawnSpec{session_id: compact(opts[:session_id]), native: native}, digest, encoded}
    else
      {:error, %Error{} = error} -> {:error, error}
      _ -> {:error, Error.new(:invalid_spec, :validation)}
    end
  end

  defp independent_policy?(opts, deadline, output, io, required) do
    layout?(io, output, deadline) and Keyword.has_key?(opts, :deadline_ms) and
      (is_nil(deadline) or deadline <= 86_400_000) and required == [] and
      match?(<<_::128>>, Keyword.get(opts, :session_id)) and
      Keyword.has_key?(opts, :drain_timeout_ms) and
      match?(%{bytes: _, overflow: _, retention_ms: _}, Keyword.get(opts, :output)) and
      output.retention_ms <= 60_000
  end

  defp layout?(io, output, deadline) do
    case {io.stdout, io.stderr, output.overflow} do
      {:discard, :discard, :block} -> true
      {:discard, :capture, :drop_oldest} -> true
      {_, _, :block} -> is_integer(deadline)
      _ -> false
    end
  end

  @max_start_bytes 245_504
  def operation({:independent_connect, mode} = op) when mode in [:initial, :recover],
    do: {:ok, op}

  def operation({:renew, n} = op) when n in 1..18_446_744_073_709_551_614, do: {:ok, op}
  def operation(:reconcile_start), do: {:ok, :reconcile_start}

  def operation({:independent_start, raw})
      when is_binary(raw) and byte_size(raw) in 1..@max_start_bytes,
      do: {:ok, {:independent_start, compact(raw)}}

  def operation(:disconnect_independent), do: {:ok, :disconnect_independent}

  def operation(op), do: Parameters.operation(op)
  def options(kind, opts), do: Parameters.options(kind, opts)
end
