# Webhooks are signed as Standard Webhooks

Requests are signed as [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks) specifies, so receivers can check them with an existing library. Each receiver has its own secret, so one of them cannot forge webhooks to another. Only workers need the secrets, so the config names environment variables, and a worker refuses to start if one is missing.

## Consequences

- `webhook-id` is the job ID, the same in every attempt, so receivers can drop duplicates. It must not contain a dot, which separates it from the timestamp in the signed text. That is why it does not include the node ID.
- Replacing a secret means restarting the workers, and there is no period in which both the old and the new one work.
