defmodule Logflare.JsonLogHandlerTest do
  use ExUnit.Case, async: false

  require Logger

  alias Logflare.JsonLogHandler

  @handler_id :logger_json

  setup do
    original = Application.get_env(:logflare, :logger_json?)

    on_exit(fn ->
      :logger.remove_handler(@handler_id)

      if is_nil(original),
        do: Application.delete_env(:logflare, :logger_json?),
        else: Application.put_env(:logflare, :logger_json?, original)
    end)
  end

  describe "add/0" do
    test "does nothing unless LOGFLARE_LOGGER_JSON is enabled" do
      Application.put_env(:logflare, :logger_json?, false)

      assert :ok = JsonLogHandler.add()
      assert {:error, {:not_found, @handler_id}} = :logger.get_handler_config(@handler_id)
    end

    test "registers a standard output handler when enabled" do
      Application.put_env(:logflare, :logger_json?, true)

      assert :ok = JsonLogHandler.add()

      assert {:ok, %{module: :logger_std_h, config: %{type: :standard_io}}} =
               :logger.get_handler_config(@handler_id)
    end
  end

  describe "handler_config/0" do
    @tag :tmp_dir
    test "writes one Google Cloud JSON object per event with all metadata", %{tmp_dir: tmp_dir} do
      path = Path.join(tmp_dir, "json.log")
      config = JsonLogHandler.handler_config()
      config = put_in(config, [:config, :type], {:file, String.to_charlist(path)})

      config =
        Map.merge(config, %{
          level: :all,
          filters: [{:only_test_process, {&log_from?/2, self()}}]
        })

      assert :ok = :logger.add_handler(@handler_id, :logger_std_h, config)

      Logger.error("something failed", user_id: 42, custom_key: "custom value")
      :ok = :logger_std_h.filesync(@handler_id)

      assert [line] = path |> File.read!() |> String.split("\n", trim: true)
      assert {:ok, entry} = Jason.decode(line)

      assert entry["severity"] == "ERROR"
      assert entry["message"] =~ "something failed"
      assert entry["custom_key"] == "custom value"
      assert entry["time"]
      refute Map.has_key?(entry, "@type")
    end
  end

  @spec log_from?(:logger.log_event(), pid()) :: :stop | :ignore
  defp log_from?(%{meta: %{pid: pid}}, pid), do: :ignore
  defp log_from?(_log_event, _pid), do: :stop
end
