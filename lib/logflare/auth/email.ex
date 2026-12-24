defmodule Logflare.Auth.Email do
  @moduledoc false
  import Swoosh.Email

  alias Logflare.Auth
  alias LogflareWeb.Endpoint
  alias LogflareWeb.Router.Helpers, as: Routes

  def auth_email(email) do
    # one token for both, so redeeming either way uses up the other
    token = Auth.gen_email_token(email)

    new()
    |> to(email)
    |> from({"Logflare", "support@logflare.app"})
    |> subject("Sign In to Logflare")
    |> text_body(
      "Sign in to Logflare with this link:\n\n#{Routes.email_url(Endpoint, :callback, token)}\n\nOr copy and paste this token into the verification form:\n\n#{token}\n\nThis link and token are valid for 30 minutes."
    )
  end

  def auth_email_no_link(email) do
    new()
    |> to(email)
    |> from({"Logflare", "support@logflare.app"})
    |> subject("Sign In to Logflare")
    |> text_body(
      "Copy and paste this token into the verification form:\n\n#{Auth.gen_email_token(email)}\n\nThis link and token are valid for 30 minutes."
    )
  end
end
