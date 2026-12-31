quote do
  alias __MODULE__.Lane, as: CommandLane
  defp child_prepare(nil,env), do: {nil,env}
  defp child_prepare(%{watcher: pin}=option,env) do
    true = Map.keys(option) == [:watcher]
    true = Enum.sort(Map.keys(pin)) == ~w(bytes path sha256)
    true = Path.type(pin["path"]) == :absolute
    %File.Stat{type: :regular,size: size} = File.lstat!(pin["path"])
    true = size == pin["bytes"] and executable_digest!(pin["path"]) == pin["sha256"]
    false = Enum.any?(env,fn {name,_} -> String.upcase(name) == "SUB_BUILD_COMMAND_OWNER_NONCE" end)
    nonce = Base.encode16(:crypto.strong_rand_bytes(32),case: :lower)
    state = %{pin: pin,nonce: nonce,buffer: "",owner_pid: nil,port: nil,monitor: nil,
      caller: self(),ending: nil,
      watcher_pid: nil,watcher_buffer: "",ready: false,admitted: false,observed: false,
      eof: false,exit: nil,down: false,closed: false,failure: nil,admission_closed: false}
    {state,[{"SUB_BUILD_COMMAND_OWNER_NONCE",nonce}|env]}
  end
  defp child_prepare(_, _), do: raise(ArgumentError,"invalid registered child owner")
  defp child_state, do: Process.get({__MODULE__,:registered_child})
  defp child_put(state), do: Process.put({__MODULE__,:registered_child},state)
  defp child_failed?, do: case child_state() do nil -> false; state -> not is_nil(state.failure) end
  defp child_close_admission do
    if child_state(), do: child_put(%{child_state()|admission_closed: true})
    :ok
  end
  defp child_note(outer,event) do
    if child_state() do
      try do
        child_note!(outer,event)
      catch
        _, _ -> child_put(%{child_state()|failure: "registered_child_observation_failed"})
      end
    end
    :ok
  end
  defp child_note!(_outer,{:outer_data,bytes}) do
    state = child_state()
    if is_nil(state.owner_pid) do
      buffer = state.buffer <> bytes
      true = byte_size(buffer) <= 65_536
      child_put(%{state|buffer: buffer})
      lines = String.split(buffer,"\n") |> Enum.drop(-1)
      matches = Enum.filter(lines,&String.starts_with?(&1,"SUB_BUILD_OWNER "))
      case matches do
        [] -> :ok
        [line] ->
          ["SUB_BUILD_OWNER",nonce,raw] = String.split(line," ")
          true = nonce == state.nonce and Regex.match?(~r/\A[1-9][0-9]{0,9}\z/,raw)
          pid = String.to_integer(raw)
          true = pid <= 4_294_967_295
          child_put(%{child_state()|owner_pid: pid,buffer: ""})
          true = executable_digest!(state.pin["path"]) == state.pin["sha256"]
          platform = if match?({:win32,_},:os.type()), do: [:overlapped_io], else: []
          port = Port.open({:spawn_executable,String.to_charlist(state.pin["path"])},platform ++
            [:binary,:eof,:exit_status,:use_stdio,:stderr_to_stdout,:hide,
             args: [~c"watch-command",Integer.to_charlist(pid)]])
          monitor = :erlang.monitor(:port,port)
          watcher_pid = case Port.info(port,:os_pid) do {:os_pid,actual} -> actual; _ -> nil end
          # Commit the original watcher Port before inspecting another fact.
          child_put(%{child_state()|port: port,monitor: monitor,watcher_pid: watcher_pid})
          true = is_integer(watcher_pid) and watcher_pid > 0
        _ -> raise "duplicate original child registration"
      end
    else
      false = String.contains?(bytes,"SUB_BUILD_OWNER ")
    end
    :ok
  end
  defp child_note!(outer,{port,{:data,bytes}}) do
    state = child_state()
    true = port == state.port
    buffer = state.watcher_buffer <> bytes
    true = byte_size(buffer) <= 256
    pieces = String.split(buffer,"\n")
    child_put(%{state|watcher_buffer: List.last(pieces)})
    for line <- Enum.drop(pieces,-1) do
      state = child_state()
      case line do
        "ready" ->
          true = not state.ready and not state.admitted and not state.observed
          child_put(%{state|ready: true})
          original = %{owner_pid: state.owner_pid,watcher_pid: state.watcher_pid,
            watcher_sha256: state.pin["sha256"],nonce_sha256: digest(state.nonce),
            original_wait_opened: true}
          :ok = CommandLane.acquired_child(Process.get({__MODULE__,:lease}),original)
          {audit,id} = Process.get({__MODULE__,:child_audit})
          write!(audit,id <> ".registered-child.json",Map.put(original,:schema,"sub.build-command.registered-child/1"))
          if state.admission_closed or state.failure != nil or
              System.monotonic_time(:millisecond) >= state.ending or not Process.alive?(state.caller) do
            child_put(%{child_state()|admission_closed: true})
            true = Port.command(outer,String.duplicate("x",64) <> "\n",[:nosuspend])
          else
            true = Port.command(outer,state.nonce <> "\n",[:nosuspend])
            child_put(%{child_state()|admitted: true})
          end
        "exited" ->
          true = state.ready and not state.observed
          child_put(%{state|observed: true})
          true = Port.command(port,<<1>>,[:nosuspend])
        _ -> raise "unexpected original child watcher protocol"
      end
    end
  end
  defp child_note!(_outer,{port,:eof}) do
    state = child_state()
    true = port == state.port and not state.eof
    child_put(%{state|eof: true})
    child_close_observed_watcher()
  end
  defp child_note!(_outer,{port,{:exit_status,status}}) do
    state = child_state()
    true = port == state.port and is_nil(state.exit) and is_integer(status)
    child_put(%{state|exit: status})
    child_close_observed_watcher()
  end
  defp child_note!(_outer,{:DOWN,monitor,:port,port,_reason}) do
    state = child_state()
    true = monitor == state.monitor and port == state.port and not state.down
    child_put(%{state|down: true})
  end
  defp child_note!(_outer,{:EXIT,port,reason}) do
    true = port == child_state().port
    if reason != :normal, do: child_put(%{child_state()|failure: "original_child_watcher_failed"})
    :ok
  end
  defp child_close_observed_watcher do
    state = child_state()
    if state.eof and is_integer(state.exit) and not state.closed do
      child_put(%{state|closed: true})
      if Port.info(state.port), do: Port.close(state.port)
    end
  end
  defp child_retire(result,deadline,parent,ref,observer) do
    case child_state() do
      nil -> result
      state ->
        if state.observed and state.eof and is_integer(state.exit) and state.down do
          valid = state.failure == nil and state.exit == 0 and state.admitted and
            state.watcher_buffer == "" and executable_digest!(state.pin["path"]) == state.pin["sha256"]
          child = %{owner_pid: state.owner_pid,watcher_pid: state.watcher_pid,
            watcher_artifact: state.pin,nonce_sha256: digest(state.nonce),
            registered_before_admission: state.admitted,original_wait_observed: true,
            watcher_eof: true,watcher_exit: state.exit,watcher_down_observed: true,valid: valid}
          result = if valid, do: result, else: Map.put(result,:state,"registered_child_observation_failed")
          Map.put(result,:registered_child,child)
        else
          if state.failure != nil or System.monotonic_time(:millisecond) >= deadline do
            send(parent,{ref,:logical_failure,"registered_child_retirement_unresolved",result.os_pid})
            CommandLane.fence(Process.get({__MODULE__,:lease}),"registered_child_retirement_unresolved")
            if is_pid(observer), do: send(observer,{:sub_build_command,ref,:retiring,self(),result.os_pid})
            child_retire_pending(result,parent,ref,observer)
          else
            watcher = state.port
            monitor = state.monitor
            receive do
              {^watcher,{:data,_}}=event -> child_note(nil,event)
              {^watcher,:eof}=event -> child_note(nil,event)
              {^watcher,{:exit_status,_}}=event -> child_note(nil,event)
              {:DOWN,^monitor,:port,^watcher,_}=event -> child_note(nil,event)
              {:EXIT,^watcher,_}=event -> child_note(nil,event)
              {^ref,:cancel} -> :ok
              {:DOWN,_,:process,_,_} -> :ok
            after max(deadline-System.monotonic_time(:millisecond),0) -> :ok end
            child_retire(result,deadline,parent,ref,observer)
          end
        end
    end
  end
  defp child_retire_pending(result,parent,ref,observer) do
    state = child_state()
    if state.observed and state.eof and is_integer(state.exit) and state.down do
      child_retire(Map.put(result,:state,"registered_child_retirement_unresolved"),
        System.monotonic_time(:millisecond),parent,ref,observer)
    else
      # The logical result has already returned. Keep both original wait
      # identities and bounded watcher protocol storage without a new deadline.
      watcher = state.port
      monitor = state.monitor
      receive do
        {^watcher,{:data,_}}=event -> child_note(nil,event)
        {^watcher,:eof}=event -> child_note(nil,event)
        {^watcher,{:exit_status,_}}=event -> child_note(nil,event)
        {:DOWN,^monitor,:port,^watcher,_}=event -> child_note(nil,event)
        {:EXIT,^watcher,_}=event -> child_note(nil,event)
        {^ref,:cancel} -> :ok
        {:DOWN,_,:process,_,_} -> :ok
      end
      child_retire_pending(result,parent,ref,observer)
    end
  end
end
