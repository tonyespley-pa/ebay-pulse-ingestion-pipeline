# ingestor

## Environment Setup

To export the environment variables from `.env`, use:

```bash
set -a
source .env
set +a
```


## Brandwatch API
When you use the API for the first time you have to authenticate with Brandwatch. This will get you an access token. The access token is stored in a credentials file (`tokens.txt` in this example). Once you've authenticated your access token will be read from that file so you won't need to enter your password again (until your token expires).

You can authenticate from command line using the provided console script `bcr-authenticate`:

```
$ bcr-authenticate
Please enter your Brandwatch credentials below
Username: example@example
Password:
Authenticating user: example@example
Writing access token for user: example@example
Writing access token for user: example@example
Success! Access token: 00000000-0000-0000-0000-000000000000
```

This will save a token in your user dir.
