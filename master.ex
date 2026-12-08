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
      map_sent: 0,
      map_done: 0,
      map_outputs: %{},
      reduce_out: %{},
      reduce_queue: [],
      reduce_done: 0,
      reduce_sent: 0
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
          # TODO: add your code here

          cond do
            state.map_sent < state.num_map_tasks -> # send to do map task
              # takes the next file
              split = Enum.at(state.files, state.map_sent)
              # sends to worker the id of the file, the file and the number of reduce tasks
              send(pid, {:map, state.map_sent, split, state.nR})
              # updates the number of map tasks that have been sent
              %{state | map_sent: state.map_sent + 1}

            state.map_done == state.num_map_tasks -> # send to do reduse task
              # takes the next file
              split = Enum.at(state.map_outputs, state.reduce_sent)
              # sends to worker the id of the file, the file and the number of reduce tasks
              send(pid, {:reduce, state.reduce_sent, files})
              # updates the number of map tasks that have been sent
              %{state | reduce_sent: state.reduce_sent + 1}

            state.map_sent != state.map_done -> # waiting for all map tasks to finsh but all map task are assind
              %{state | idle_workers: [pid | state.idle_workers]}

            true -> # all jobs assined / done
              state
          end

        # map worker completes
        {:map, pid, n, files} -> # Worker pid has completed map task n. list
                                # is a list of tuples {r, file}, where file
                                # stores the map output to be processed by
                                # reduce task r
          IO.puts("Got map task complete from worker #{inspect(pid)}")

          # Store each map output file under its reducer ID
          map_outputs =
            Enum.reduce(files, state.map_outputs, fn {r, file}, acc ->
              Map.update(acc, r, [file], fn existing ->
                [file | existing]
              end)
            end)

          map_completed = state.map_done + 1
          state = %{state | map_done: map_completed, map_outputs: map_outputs}

          cond do
            state.map_sent < state.num_map_tasks -> # can assine to a new map tasks
              # takes the next file
              split = Enum.at(state.files, state.map_sent)
              # sends to worker the id of the file, the file and the number of reduce tasks
              send(pid, {:map, state.map_sent, split, state.nR})
              # updates the number of map tasks that have been sent
              %{state | map_sent: state.map_sent + 1}

            map_completed == state.num_map_tasks -> # send to do reduse task, with all idle workers
              # Get the workers available
              workers = [pid | state.idle_workers]
              # Create a queue containing all reducer IDs
              reduce_queue = Enum.to_list(0..(state.nR - 1))
              state = %{state | reduce_queue: reduce_queue}

              # Assign reduce tasks to available workers
              Enum.reduce(workers, state, fn worker acc ->
                case acc.reduce_queue do
                  [r | remaining] ->
                    # Get all map output files for this reducer
                    reducer_files = Map.get(acc.map_outputs, r, [])

                    # Send the reduce task
                    send(worker, {:reduce, r, reducer_files})

                    IO.puts("Sent reduce task #{r} to #{inspect(worker)}")

                    # Remove the assigned task from the queue
                    %{acc | reduce_queue: remaining}

                  [] ->
                    # No reduce tasks left, worker becomes idle
                    %{acc | idle_workers: [worker | acc.idle_workers]}
                  end
              end)

            true -> # waiting for all map tasks to finsh but all map task are assind
              %{state | idle_workers: [pid | state.idle_workers]}

          end

        # reduce worker completes
        {:reduce, pid, n, file} -> # Worker pid has completed reduce task n. file stores the output of the task.
          IO.puts("Got reduce task complete from worker #{inspect(pid)}")
          # TODO: add your code here
          reduce_out = Map.put(state.reduce_out, n, file)
          state = %{state | reduce_out: reduce_out}

          # Don't forget to return state at the end
          # TODO: if all reduce tasks done, dont send new tasks out
          # TODO: if not all reduce tasks done, send new reduse task out
          case state.reduce_queue do
            [r | remaining] ->
              # Get all map output files for this reducer
              reducer_files = Map.get(acc.map_outputs, r, [])

              # Send the reduce task
              send(worker, {:reduce, r, reducer_files})

              IO.puts("Sent reduce task #{r} to #{inspect(worker)}")

              # Remove the assigned task from the queue
              %{acc | reduce_queue: remaining}

            [] ->
              # No reduce tasks left, worker becomes idle
              %{acc | idle_workers: [worker | acc.idle_workers]}
          end


        # failed worker
        {:DOWN, _, :process, pid, reason} ->
          IO.puts("worker #{inspect(pid)} is down")
          # TODO: add your code here

          # Don't forget to return state at the end
          %{state | _}

        end # receive

    run(state)
  end # run
end
# module
