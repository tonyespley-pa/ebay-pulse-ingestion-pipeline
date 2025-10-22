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

## Running the Prefect job
Start a Prefect server as follows:

```bash
docker run -d \
  --name prefect-server \
  -e PREFECT_UI_API_URL=http://localhost:4200/api \
  -p 4200:4200 \
  prefecthq/prefect:3-latest \
  prefect server start --host 0.0.0.0
```
This is the Prefect manager that orchestrates the work.

When running the job, make sure to set `PREFECT_API_URL=http://127.0.0.1:4200/api` so
the Prefect library in the job knows to register with that server.

The current `main.py` reads a `since` parameter from the command line. So, starting can be:

```bash
python src/main.py 90d &>pipeline.log &
```
which will start the main job pulling data for the last 90 days and logging into the file
`pipeline.log`. Following the log with:

```bash
tail -f pipeline.log
```

### Query Definitions
The current `main.py` looks at query definitions in the file `query_list.json`. If you want
to go for *all* the queries, update line 189 of `src/main.py` to read from the file
`query_list_all.json`.

### Looking at the Prefect UIT
You can now browse to http://localhost:4200/ to view the Prefect UI.

### Running job orchestration on a remote server
If running on a remove server, make sure to port-forward port `4200` to your localhost:
```bash
ssh -L 4200:localhost:4200 willem@<the-remote-server>
```

That way you can still view the Prefect UI on your own machine by browsing to 
http://localhost:4200/