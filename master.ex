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
    state =
      receive do
        # idle worker handshake
        {:idle, pid} -> # handshake by which worker pid announces that it is available
          IO.puts("Got idle from worker #{inspect(pid)}: handshake")
          Process.monitor(pid)
          map_send(pid, state)

        # map worker completes
        {:map, pid, n, files} -> # Worker pid has completed map task n. list
                                # is a list of tuples {r, file}, where file
                                # stores the map output to be processed by
                                # reduce task r
          IO.puts("Got map task #{n} complete from worker #{inspect(pid)}")

          # Store each map output file under its reducer ID
          map_outputs =
            Enum.reduce(files, state.map_outputs, fn {r, file}, acc ->
              Map.update(acc, r, [file], fn existing ->
                [file | existing]
              end)
            end)

          completed_maps = MapSet.put(state.completed_maps, n)
          map_done = state.map_done + 1
          active_tasks = Map.delete(state.active_tasks, pid)

          state = %{state | map_done: map_done, map_outputs: map_outputs, completed_maps: completed_maps, active_tasks: active_tasks}

          map_send(pid, state)

        # reduce worker completes
        {:reduce, pid, n, file} -> # Worker pid has completed reduce task n. file stores the output of the task.
          IO.puts("Got reduce task complete from worker #{inspect(pid)}")

          completed_reduces = MapSet.put(state.completed_reduces, n)
          reduce_out = Map.put(state.reduce_out, n, file)
          active_tasks = Map.delete(state.active_tasks, pid)

          state = %{state | reduce_out: reduce_out, completed_reduces: completed_reduces, active_tasks: active_tasks}

          if MapSet.size(completed_reduces) == state.nR do
            send(state.parent, {:done, reduce_out})
            state
          else
            reduce_send(pid, state)
          end


        # failed worker
        {:DOWN, _, :process, pid, reason} ->
          IO.puts("worker #{inspect(pid)} is down due to #{reason}")

          #remove idle worker
          idle_workers = List.delete(state.idle_workers, pid)
          #pop the task that was assiigned
          {task, active_tasks} = Map.pop(state.active_tasks, pid)
          state = %{state | active_tasks: active_tasks, idle_workers: idle_workers}

          case task do
            # for doing a map task
            {:map, n} ->
              # adds to queue if not completed
              if MapSet.member?(state.completed_maps, n) do
                state
              else
                state = %{state | map_queue: [n | state.map_queue]}
                # resinges if free worker
                case state.idle_workers do
                  [next_worker | rest] ->
                    map_send(next_worker, %{state | idle_workers: rest})
                  [] ->
                    state
                end
              end

            # for when a reduce task
            {:reduce, r} ->
              # adds to queue if not completed
              if MapSet.member?(state.completed_reduces, r) do
                state
              else
                state = %{state | reduce_queue: [r | state.reduce_queue]}
                # resinges if free worker
                case state.idle_workers do
                  [next_worker | rest] ->
                    reduce_send(next_worker, %{state | idle_workers: rest})
                  [] ->
                    state
                end
              end

            # for when not doing a task
            nil ->
              state
          end

        end # receive
    run(state)
  end # run

  # Make a map send function
  defp map_send(worker, acc) do
    case acc.map_queue do
      [n | remaining] ->
        # Get file for this map
        map_file = Enum.at(acc.files, n)

        # Send the map task
        send(worker, {:map, n, map_file, acc.nR})
        active_tasks = Map.put(acc.active_tasks, worker, {:map, n})

        IO.puts("Sent map task #{n} to #{inspect(worker)}")

        # Remove the assigned task from the queue
        %{acc | map_queue: remaining, active_tasks: active_tasks}

      [] ->
        # check if last
        cond do
          # the last map task, send all to reduce task
          acc.map_done == acc.num_map_tasks ->
            # Get the workers available
            workers = [worker | acc.idle_workers]

            acc = %{acc | idle_workers: []}

            Enum.reduce(workers, acc, fn w, state ->
              reduce_send(w, state)
            end)

          # not the last
          true ->
            %{acc | idle_workers: [worker | acc.idle_workers]}
        end
    end
  end

  # Make a reduce send function
  defp reduce_send(worker, acc) do
    case acc.reduce_queue do
      [r | remaining] ->
        # Get all map output files for this reducer
        reducer_files = Map.get(acc.map_outputs, r, [])

        # Send the reduce task
        send(worker, {:reduce, r, reducer_files})
        active_tasks = Map.put(acc.active_tasks, worker, {:reduce, r})

        IO.puts("Sent reduce task #{r} to #{inspect(worker)}")

        # Remove the assigned task from the queue
        %{acc | reduce_queue: remaining, active_tasks: active_tasks}

      [] ->
        # No reduce tasks left, worker becomes idle
        %{acc | idle_workers: [worker | acc.idle_workers]}
    end
  end
end
# module
