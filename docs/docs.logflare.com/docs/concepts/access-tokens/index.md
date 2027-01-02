---
sidebar_position: 4
---

# Access Tokens

Logflare uses access tokens for user API authentication. These access tokens must be provided with each API requests, with the exception of resources that have authentication disabled by the user.

[Access Tokens Dashboard](https://logflare.app/access-tokens)

## Scopes

Access tokens can be scoped to specific functionality.

1. `ingest` - allows ingestion of events into sources.
2. `query` - allows querying of Logflare Endpoints.
3. `private` - required for the Logflare Management API.

`ingest` and `query` scopes can be scoped to specific sources and endpoints. It is recommended to use the least privileged token for the given task, especially for public ingestion.

Access tokens are scoped to the account that issued them, not to a team. The Management API only returns and changes resources owned by that account. Unlike the dashboard, the API does not let you switch teams.

For Terraform or Pulumi, use a `private` token issued under the target team's owner account. A token issued under a team member's own account cannot manage that team's resources, even if the member can edit them in the dashboard.

## Discovering ingest sources

Use `GET /api/ingest-sources` to discover the sources available to an ingest access token. The JSON response contains only each source's `token` and `name`; send `Accept: text/csv` for RFC 4180 CSV with a `token,name` header. The endpoint accepts account-wide `ingest` and private tokens, as well as source-scoped `ingest:source:<source-id>` tokens. Deprecated `ingest:collection:<source-id>` scopes remain supported. Responses are not cached.

## Managing Access Tokens

Access tokens can be created under the [Manage Access Tokens page](https://logflare.app/access-tokens).

First, click on **Create access token** button.

![Click on the Create access token button](./create-access-token-button.png)

Then, enter a description for the token for reference. Click on **Create** once you are done.

![Enter a description](./create-description.png)

You will be shown the access token ony **once**. Do copy the token to a safe location.
 
![Example token](./create-success.png)

To revoke access tokens, clikc on the **Revoke** button. This would immediately reject all incoming API requests.

![Revoke token](./revoke.png)

### Tokens created by team members

The **Created by** column shows which team member created a token. When that member leaves or is removed from the team, or the team is deleted, their tokens are revoked. Create the tokens that your integrations use as the account owner, so that they keep working when the team changes. Tokens with no recorded creator stay valid until you revoke them.

Only the account owner can authorize OAuth applications and manage authorized applications.

## Authentication

There are 3 supported methods to attach an access token with an API request:

1. Using the `Authorization` header, with the format `Authorization: Bearer your-access-token-here`
2. Using the `X-API-KEY` header, with the format `X-API-KEY: your-access-token-here`
3. Using the `api_key` query parameter, wuth the format `?api_key=your-access-token-here`

## Client-side is Public

For client-side use, choose the narrowest scope that works, such as `ingest` restricted to a specific source. Tokens scoped only to `ingest` or `query` cannot access the Management API.

Keep `private` tokens server-side because they grant broad access to the issuing account. For automation, load the token from a secret manager at runtime instead of committing it to your configuration.

## Rotation

When rotating access tokens for client-side access tokens, we recommend creating another client-side token and performing a gradual shift to the new token before revoking the old token.

Revoking the old token while clients are still on it would result in API request errors on the client.
