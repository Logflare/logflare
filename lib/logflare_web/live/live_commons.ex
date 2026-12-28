defmodule LogflareWeb.LiveCommons do
  @moduledoc false
  import Phoenix.LiveView

  defmacro __using__(_context) do
    quote do
      def handle_info({:clear_flash, key}, socket) when is_binary(key) do
        {:noreply, clear_flash(socket, key)}
      end
    end
  end
end
