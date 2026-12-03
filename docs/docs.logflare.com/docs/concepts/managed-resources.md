---
sidebar_position: 7
---

# Managed Resources

An infrastructure as code (IaC) tool, such as `logflare-iac`, can manage sources, endpoints, alerts and the account through the Management API. Mark these resources as managed. The web UI then locks them, so a change in the UI does not drift from the code.

## Mark a resource as managed

Set these optional fields with a `POST` or `PUT` request to `/api/sources`, `/api/endpoints` or `/api/alerts`. The `GET` responses return them.

- `managed_by`: the name of the tool, for example `logflare-iac`. At most 64 characters: letters, digits, `.`, `_` and `-`.
- `managed_by_url`: an absolute `http://` or `https://` URL, for example the repository that holds the resource definition. At most 2048 characters. It needs `managed_by`.

Send `null` to clear a field. An empty string returns an error. A `managed_by_url` without `managed_by` returns an error.

```bash
curl -X PUT 'https://api.logflare.app/api/alerts/YOUR-ALERT-TOKEN' \
  -H 'X-API-KEY: YOUR-ACCESS-TOKEN' \
  -H 'Content-Type: application/json' \
  -d '{"managed_by": "logflare-iac", "managed_by_url": "https://github.com/acme/logflare-infra"}'
```

## What the web UI does

While `managed_by` is set, the web UI shows a notice with the tool name and the `managed_by_url` link. It hides the actions that change or delete the resource, and refuses them on the server. You can still view the resource and run its queries.

The UI also refuses to delete a backend or a source when a managed resource in the same account depends on it. This check runs before the delete. It is not atomic with an IaC apply that runs at the same time.

The Management API does not check `managed_by`. A write through the API always works.

## Unlock a resource

Use one of these:

- Click **Unlock** on the notice in the web UI, then confirm. This clears `managed_by` and `managed_by_url`.
- Set `managed_by` and `managed_by_url` to `null` through the Management API.

If the IaC tool still manages the resource, its next apply locks the resource again and replaces your changes. Remove the resource from the tool first.

## Manage an account

The account has the same `managed_by` and `managed_by_url` fields, with the same rules. Set them with a `PUT` or `PATCH` request to `/api/account`. The `GET` response returns them.

The request can also set these account settings: `name`, `email_preferred`, `email_me_product`, `system_monitoring` and the `bigquery_*` settings. To set the team name, send `"team": {"name": "..."}`. Any other field returns an error. A boolean setting cannot be `null`.

The `GET` response shows `null` for a BigQuery setting that uses the Logflare default, the same as the account page. Send the `GET` values back unchanged, and nothing changes. A Free plan cannot change a `bigquery_*` setting.

While the account is managed, the web UI:

- cannot create sources, endpoints or alerts,
- cannot change these account settings or the team name,
- cannot delete the account,
- cannot invite or remove team members or change the account owner. Manage the members with the [team members API](./team-members.md).

Existing resources keep their own lock. Access tokens and billing stay editable. A member can still leave the team.

To unlock the account, the account owner clicks **Unlock** on the account page. Or set `managed_by` and `managed_by_url` to `null` through the API.
