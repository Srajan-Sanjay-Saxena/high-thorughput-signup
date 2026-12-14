# Future work

## HMAC key migration (deferred, not in v1)

`userId = HMAC(secret, googleSub)`, so changing the secret changes every user's ID. When a key change is needed:

- Treat each key as an object with:
  - **access level** (e.g. `write+read` for the current key, `read` for old ones),
  - **version**,
  - **fingerprint** (to verify every instance loaded the same key).
- **New signups** use only the newest key.
- **Existing users** are resolved with old keys **for reads only** while migration is in progress.
- Old keys stay available, read-only, until migration finishes.
