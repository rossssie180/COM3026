defmodule Master do

  def start(files, nR) do
    # files - list of input files
    # nR - number of reduce tasks
    # returns - process identifier
    spawn(Master, :init, [files, nR, self()])
  end

  def wait_until_done() do
    # blocks until the master has finished processing the job
    receive do
      m -> m
    end
  end

  def init(files, nR, parent) do
    state = %{
      parent: parent,
      files: files,
      nR: nR,
      idle_workers: [],
      num_map_tasks: length(files),
      map_queue: Enum.to_list(0..(length(files) - 1)),
      map_done: 0,
      map_outputs: %{},
      reduce_out: %{},
      reduce_queue: Enum.to_list(0..(nR - 1)),
      active_tasks: %{},
      completed_maps: MapSet.new(),
      completed_reduces: MapSet.new(),
      pending_maps: [],
      pending_reduces: []
    }

    run(state)
  end


  def run(state) do
      receive do
        # idle worker handshake
        {:idle, pid} -> # handshake by which worker pid announces that it is available
          IO.puts("Got idle from worker #{inspect(pid)}: handshake")
          Process.monitor(pid)
          state = map_send(pid, state)
          run(state)

        # map worker completes
        {:map, pid, n, files} -> # Worker pid has completed map task n. list
                                # is a list of tuples {r, file}, where file
                                # stores the map output to be processed by
                                # reduce task r
          IO.puts("Got map task #{n} complete from worker #{inspect(pid)}")
          active_tasks = Map.delete(state.active_tasks, pid)
          state = %{state | active_tasks: active_tasks}

          #ignore duplicate comletion if task n finished
          state =
            if MapSet.member?(state.completed_maps, n) do
              state
            else
              map_outputs =
                Enum.reduce(files, state.map_outputs, fn {r, file}, acc ->
                  Map.update(acc, r, [file], fn existing -> [file | existing] end)
                end)

                completed_maps = MapSet.put(state.completed_maps,n)
                map_done = state.map_done + 1

                %{
                  state
                  | map_done: map_done,
                    map_outputs: map_outputs,
                    completed_maps: completed_maps
                }
            end

          state = map_send(pid, state)
          run(state)

        # reduce worker completes
        {:reduce, pid, n, file} -> # Worker pid has completed reduce task n. file stores the output of the task.
          IO.puts("Got reduce task complete from worker #{inspect(pid)}")
          active_tasks = Map.delete(state.active_tasks, pid)
          state = %{state | active_tasks: active_tasks}

          state =
            if MapSet.member?(state.completed_reduces, n) do
              state
            else
              completed_reduces = MapSet.put(state.completed_reduces, n)
              reduce_out = Map.put(state.reduce_out, n, file)
              %{state | reduce_out: reduce_out, completed_reduces: completed_reduces}
            end

          #send ordered list o outptu files and stop loop
          if MapSet.size(state.completed_reduces) == state.nR do
            out_files = Enum.map(0..(state.nR - 1), fn r -> Map.fetch!(state.reduce_out, r) end)
            send(state.parent, {:done, out_files})
          else
            state = reduce_send(pid, state)
            run(state)
        end

        # failed worker
        {:DOWN, _, :process, pid, reason} ->
          IO.puts("worker #{inspect(pid)} is down due to #{reason}")

          #remove idle worker
          idle_workers = List.delete(state.idle_workers, pid)
          #pop the task that was assiigned
          {task, active_tasks} = Map.pop(state.active_tasks, pid)
          state = %{state | active_tasks: active_tasks, idle_workers: idle_workers}

          state =
            case task do
              {:map, n} ->
                requeue_and_assign_map(n, state)

              {:reduce, r} ->
                requeue_and_assign_reduce(r, state)

              nil ->
                state
            end

      run(state)

      #5sec straggler timeouts
      {:timeout, {:map, n}, worker} ->
        if Map.get(state.active_tasks, worker) == {:map, n} and
             not MapSet.member?(state.completed_maps, n) do
          IO.puts("Map task #{n} timed out on #{inspect(worker)}, reassigning")
          requeue_and_assign_map(n, state)
        else
          state
        end
        |> run()

      {:timeout, {:reduce, r}, worker} ->
        if Map.get(state.active_tasks, worker) == {:reduce, r} and
             not MapSet.member?(state.completed_reduces, r) do
          IO.puts("Reduce task #{r} timed out on #{inspect(worker)}, reassigning")
          requeue_and_assign_reduce(r, state)
        else
          state
        end
        |> run()
    end
  end

#helpers

  defp requeue_and_assign_map(n, state) do
    if MapSet.member?(state.completed_maps, n) or n in state.map_queue do
      state
    else
      state = %{state | map_queue: [n | state.map_queue]}

      case state.idle_workers do
        [next_worker | rest] ->
          map_send(next_worker, %{state | idle_workers: rest})

        [] ->
          state
      end
    end
  end

  defp requeue_and_assign_reduce(r, state) do
    if MapSet.member?(state.completed_reduces, r) or r in state.reduce_queue do
      state
    else
      state = %{state | reduce_queue: [r | state.reduce_queue]}

      case state.idle_workers do
        [next_worker | rest] ->
          reduce_send(next_worker, %{state | idle_workers: rest})

        [] ->
          state
      end
    end
  end

  defp map_send(worker, acc) do
    case acc.map_queue do
      [n | remaining] ->
        map_file = Enum.at(acc.files, n)
        send(worker, {:map, n, map_file, acc.nR})
        Process.send_after(self(), {:timeout, {:map, n}, worker}, 5000)

        active_tasks = Map.put(acc.active_tasks, worker, {:map, n})
        IO.puts("Sent map task #{n} to #{inspect(worker)}")
        %{acc | map_queue: remaining, active_tasks: active_tasks}

      [] ->
        cond do
          acc.map_done == acc.num_map_tasks ->
            workers = [worker | acc.idle_workers]
            acc = %{acc | idle_workers: []}

            Enum.reduce(workers, acc, fn w, state ->
              reduce_send(w, state)
            end)

          true ->
            %{acc | idle_workers: [worker | acc.idle_workers]}
        end
    end
  end

  defp reduce_send(worker, acc) do
    case acc.reduce_queue do
      [r | remaining] ->
        reducer_files = Map.get(acc.map_outputs, r, [])
        send(worker, {:reduce, r, reducer_files})
        Process.send_after(self(), {:timeout, {:reduce, r}, worker}, 5000)

        active_tasks = Map.put(acc.active_tasks, worker, {:reduce, r})
        IO.puts("Sent reduce task #{r} to #{inspect(worker)}")
        %{acc | reduce_queue: remaining, active_tasks: active_tasks}

      [] ->
        %{acc | idle_workers: [worker | acc.idle_workers]}
    end
  end
end
