defmodule Logflare.Auth.EmailTest do
  use ExUnit.Case, async: true

  alias Logflare.Auth.Email

  test "the sign-in link and the paste-in code are the same token" do
    body = Email.auth_email("same@logflare.app").text_body
    [link_token] = Regex.run(~r{/auth/email/callback/(\S+)}, body, capture: :all_but_first)

    assert String.contains?(String.replace(body, link_token, "", global: false), link_token)
  end
end
