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
        {:map, n, file, nR} ->
          content = File.read!(file)
          kvs = state.mapf.(file, content)

          #partition emitted pairs into nR reduer buckets
          grouped = Enum.group_by(kvs, fn {k, _v} -> state.hash.(k, nR) end)

          #write each bucket to a file and send the file name to the master
          files =
            Enum.map(grouped, fn {r, bucket_kvs} ->
              out_file = "mr-map-#{n}-#{r}-#{inspect(self())}"

              lines =
                Enum.map(bucket_kvs, fn kv ->
                  "#{inspect(kv, printable_limit: :infinity)}\n"
                end)

              File.write!(out_file, lines)
              {r, out_file}
            end)

          send(state.master, {:map, self(), n, files})
          state

        # Reduce task from the master
        {:reduce, n, files} ->
          #read and deserialize all intermediate key/value pairs from the files
          intermediate =
            Enum.flat_map(files, fn f ->
              File.read!(f)
              |> String.split("\n", trim: true)
              |> Enum.map(fn line -> Code.eval_string(line) |> elem(0) end)
            end)
            #sort by key, group identical keys together, and apply the reduce function to each group
          reduced =
            intermediate
            |> Enum.sort_by(fn {k, _v} -> k end)
            |> Enum.chunk_by(fn {k, _v} -> k end)
            |> Enum.map(fn [{k, _v} | _] = slice ->
              vals = Enum.map(slice, fn {_k, v} -> v end)
              {k, state.reducef.(k, vals)}
            end)

          out_file = "mr-out-#{n}-#{inspect(self())}"

          lines =
            Enum.map(reduced, fn kv ->
              "#{inspect(kv, printable_limit: :infinity)}\n"
            end)

          File.write!(out_file, lines)
          send(state.master, {:reduce, self(), n, out_file})
          state
      end

    run(state)
  end
end
