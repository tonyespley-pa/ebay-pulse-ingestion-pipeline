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


## Persisting to Google Bucket, Weaviate and Clickhouse: 
1. Update the .env using the .env-example.
2. Store the google bucket credentials in a secure location and update GOOGLE_APPLICATION_CREDENTIALS to point to its path
3. Export env variables by running: 
  ```bash
  set -a
  source .env
  set +a
  ```
4. depending on your setup you may need to manually export some of the variables from settings.py (such as weaviate and clickhouse host)
5. In the scripts dir you will find the scripts for persisting to the databases. 
6. The current process to populate google bucket is to:
  1. run transform_chunked_document - using existing tragged and embedded documents that are already on disk
  2. run store_to_google.py to populate the bucket. 
7. If you prefer a neat terminal output you can export LOGURU_LEVEL=WARNING
8. run persist_to_clickhouse.py to populate the clickhouse database - You will need to point it to the blob store prefix. Current speed is 3M datapoints in 15 min.
9. run persist_to_weaviate.py to populate the weaviate database - You will need to point it to the blob store prefix. Make sure that you have ample RAM for weaviate (4G is too little, 24G is plenty). The current speed is 3M datapoints in 3 hours


Check the number of objects in your wevaiate db using: 
docker exec 7c47891c6654 wget --timeout=10 --post-data='{"query":"query{Aggregate{PostCollection{meta{count}}}}"}' --header="Content-Type: application/json" -qO- http://localhost:8080/v1/graphql


# Destroy your vast AI instances

Make sure you have .env exported first using 
set -a; source .env; set +a 

export VAST_API_KEY=$(echo $VASTAI_API_TOKEN)

To destroy just the prefixed elements do this instead:
vastai show instances | grep <VASTAI_LABEL_BASE> | awk '{print $1}' | xargs vastai destroy instances

To destroy !!!ALL!!! vast instances
vastai show instances | awk 'NR>1 {print $1}' | xargs vastai destroy instances

Check if there is any unwanted output and rm output/*

If stopping midway you may want to restart the classification agent images
cd classification-agent
docker compose down 
docker compose up -d

go to flower on  http://localhost:4300/workers and check that all counters are 0.

# running the pipeline 
nohup python src/main.py 1d &>pipeline.log &

to inspect the logs:
lnav pipeline.log


# setting up prefect concurrency limit 
prefect concurrency-limit create brandwatch-queries 5
prefect concurrency-limit create ingesting 16
prefect concurrency-limit create tagging 16


# running observability
to check influxdb go to localhost:4400 
To check prefect go to localhost:4200
to check flow go to localhost:4300

check if there are any prefect jobs:
prefect flow-run ls 


# canceling a prefect job requires refreshing haproxy.cfg
cd haproxy
docker compose down
sudo vi haproxy.cfg 

remove the servers from the last run in the file

## Observability Panes

These are the consoles available for view. These are published ports on the machine.

* port 4200 - Prefect UI, showing flows and tasks and stuff
* port 4300 - Flower UI, showing Celery workers
* port 4400 - InfluxDB UI, showing metrics of all moving parts
* port 4500 - Grafana UI, for advanced dashboards on top of InfluxDB
* port 4600 - RabbitMQ UI, showing queues

Easy way to get access to these from remote:
```bash
ssh -L4300:localhost:4300 -L4200:localhost:4200 -L4400:localhost:4400 -L4500:localhost:4500 genie@20.39.221.98
```
