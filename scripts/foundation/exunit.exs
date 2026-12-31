Code.require_file("formatter.exs", __DIR__)
{:ok, _} = Application.ensure_all_started(:ex_unit)
ExUnit.configure(formatters: [ExUnit.CLIFormatter, Sub.Foundation.Formatter])
Mix.Task.run("test", System.argv())
