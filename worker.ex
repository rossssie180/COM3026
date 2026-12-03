defmodule Worker do

  def init(mapf, reducef, hash, master) do
    state = %{
      mapf: mapf, #
      reducef: reducef, #
      hash: hash, # intermediate key/value pair
      master: master # process identifier of the master
    }

    send(master, {:idle, self()})
    run(state)
  end

  def run(state) do
    state =
      receive do
        # Map task from the master
        {:map, n, file, nR} -> # execute map task n on the input file split.
                                # nR is the number of reduce tasks, which the
                                # worker needs to compute the hash
          IO.puts("Got map task from master")
          # TODO: add your code here
          # Don't forget to return state at the end


        # Reduce task from the master
        {:reduce, n, files} -> # Execute reduce task n on the intermediate files in the list files
          # TODO: add your code here
          # Don't forget to return state at the end

      end

    run(state)
  end
end
