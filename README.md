# airline-hubs

Route network optimisation and hub (transfer node) identification in an airline network.

Stack: Apache Spark (PySpark, standalone cluster in Docker), Python (networkx, OR-Tools), Power BI Desktop.

## Requirements

- Docker Desktop with WSL2
- about 16 GB of RAM for Docker (20-24 GB recommended in `.wslconfig`)
- about 4 GB of free disk space per year of data

## Starting the cluster

```
docker compose build
docker compose up -d
```

- Spark Master UI: http://localhost:8080 (should show 3 workers in the ALIVE state)
- Worker UI: http://localhost:8081, 8082, 8083
- Driver UI (while a job is running): http://localhost:4040

Cluster test:

```
docker compose exec spark-client /opt/spark/bin/spark-submit /opt/jobs/smoke_test.py
```

## Data

Sources: BTS On-Time Performance (US domestic flights), BTS T-100 Segment (passengers, seats, flights) and the OpenFlights airports table (coordinates).

1. Download OTP and airports (year 2025 by default, more years via `--years`):

```
docker compose exec spark-client python3 /opt/scripts/download_data.py --years 2025
```

Files go to `data/raw/otp/` and `data/raw/airports/`. Existing files are skipped, `--force` downloads them again, `--months 1 2 3` limits the range of months.

2. Download T-100 Segment manually from BTS:
   - table page (Air Carrier Statistics database, All Carriers): https://transtats.bts.gov/Tables.asp?QO_VQ=EEE
   - the **T-100 Domestic Segment (All Carriers)** row, Download link, or directly: https://transtats.bts.gov/DL_SelectFields.aspx?gnoyr_VQ=GEE&QO_fu146_anzr=Nv4%20Pn44vr45
   - Filter Year: 2025, Filter Period: All Months
   - fields: Year, Month, UniqueCarrier, Origin, Dest, DepPerformed, Seats, Passengers, Distance and Class (if available); untick the rest
   - save the unzipped CSV file (e.g. `T_T100D_SEGMENT_ALL_CARRIER.csv`) in `data/raw/t100/`

3. Convert to Parquet:

```
docker compose exec spark-client /opt/spark/bin/spark-submit /opt/jobs/ingest.py
```

Output: `data/processed/otp`, `data/processed/airports`, `data/processed/t100` (T-100 is skipped if there are no files).

## Gold layer

```
docker compose exec spark-client /opt/spark/bin/spark-submit /opt/jobs/build_gold.py
```

Output in `data/gold/`:

- `routes`: directed routes (origin, dest) with T-100 data (flights, seats, passengers, load factor; scheduled passenger service only, Class = F) and OTP data (number of flights, cancellation rate, average delays). The `flights` column holds T-100 flights, or OTP flights for routes that appear only in OTP; `has_t100` and `has_otp` show the source.
- `airports`: airports with coordinates, degree (`degree`: number of unique neighbours, also `out_degree` and `in_degree`), traffic (flights, passengers), average departure delay and cancellation rate.

At the end the job prints the number of routes, source coverage and the 15 airports with the highest degree and passenger traffic (a good sanity check: ATL, ORD, DFW and DEN should be at the top).

## Hubs (Stage 3)

```
docker compose exec spark-client python3 /opt/analysis/hubs.py
```

The module builds a directed graph from `gold/routes` with at least 52 flights per year (about once a week; constant `MIN_FLIGHTS`) and computes, for each airport:

- `degree`, `out_degree`, `in_degree`: number of unique neighbours (undirected, outgoing, incoming)
- `strength_flights`, `strength_passengers`: total flights and passengers over all arrivals and departures
- `pagerank`: weighted by the number of flights
- `betweenness`: betweenness on shortest paths (hop count); `betweenness_weighted` uses weights inversely proportional to the number of flights
- `hub_score`: mean percentile of four metrics (degree, strength_flights, pagerank, betweenness), `hub_rank`: rank position, `is_hub`: the top 30 airports
- `size_class`: large / medium / small / nonhub by share of passenger traffic (thresholds 1%, 0.25%, 0.05%, modelled on FAA categories)
- `ref_hub`, `ref_carriers`: an airport where at least 5% of the departures of one of the major carriers (AA, DL, UA, WN, AS, B6, NK, F9) take place is a reference point for validation

Results in `data/gold/hubs/`: `hubs.parquet`, `hubs.csv` (for Power BI) and `sensitivity.csv` (ranking comparison for thresholds of 1, 12, 52 and 365 flights per year).

## Network optimisation (Stage 4)

```
docker compose exec spark-client python3 /opt/analysis/phub.py
```

Run it after `hubs.py` (it uses `data/gold/hubs/hubs.parquet`). Running time is about a minute.

Model: p-hub median with multiple allocation (UMApHMP). Every pair of airports (i, j) flies through the pair of hubs (k, m) that minimises the cost `d(i,k) + α·d(k,m) + d(m,j)`, and the whole network minimises the demand-weighted cost. Assumptions and parameters (constants at the top of the file):

- nodes: the 80 largest airports (by passengers) with coordinates
- distances: great circle (haversine) in miles
- α = 0.6: discount on the inter-hub leg (sensitivity analysis for 0.4 and 0.8)
- p from 3 to 10
- demand: two models, `gravity` (product of airport passenger traffic, because there is no O&D matrix) and `observed` (passengers on direct T-100 segments, symmetrised). Both are approximations: airport traffic includes connecting passengers, and T-100 segments are not origin-destination demand (that would require DB1B data)
- solution: heuristic (greedy start and local search with hub swaps, 4 starts), with correctness checked by exhaustive search on the 25 largest airports (p = 2-4)
- cost is expressed in mile-equivalents (the inter-hub leg is counted with the α multiplier), so it can be lower than the cost of the direct network; `cost_vs_direct` is the hub network cost relative to the all-pairs direct network

Results in `data/gold/phub/`:

- `phub_results.csv` and `.parquet`: for each configuration (demand, alpha, p) the cost, selected hubs, real hubs (top p by `hub_rank` from Stage 3), cost gap in percent (`real_gap_pct`) and number of shared hubs (`overlap`)
- `phub_assignments.csv` and `.parquet`: for each configuration the assignment of airports to the nearest selected hub (for drawing connections on a map)

## Scaling benchmark (Stage 5)

```
docker compose exec spark-client python3 /opt/scripts/run_benchmark.py
```

The same aggregation of raw OTP CSV files (number of flights, average delays and cancellations per route and carrier) is run on 1, 2 and 3 workers (`spark.cores.max` = 2, 4, 6) and in pandas (single process). Each Spark configuration has 3 runs, and the first one is discarded as a warm-up (JVM, file cache); one extra warm-up run is done beforehand. The whole benchmark takes about ten to fifteen minutes. Options: `--reps N`, `--skip-pandas`, `--append`.

Results in `data/benchmark/`: `benchmark_results.csv` (all runs) and `benchmark_summary.csv` (workers, cores, seconds, speedup, efficiency, vs_pandas). Note: the raw CSV files are read through a shared Windows (WSL) folder, so if the speedup is small, file reads may be the bottleneck rather than computation.

## High availability (Stage 6)

HA mode is a standby Spark master backed by ZooKeeper (the `docker-compose.ha.yml` file is layered on top of the base one):

```
docker compose down
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d
```

After about half a minute, one of the UIs (http://localhost:8080 or http://localhost:8090) shows the master in the ALIVE state and the other one in STANDBY. Which one is the leader depends on the start order. To avoid passing `-f` with every command, in PowerShell you can set `$env:COMPOSE_FILE="docker-compose.yml;docker-compose.ha.yml"`.

Demo scenario:

1. Start a long job (about 4-5 minutes, prints an iteration every few seconds):

```
docker compose -f docker-compose.yml -f docker-compose.ha.yml exec spark-client /opt/spark/bin/spark-submit /opt/jobs/ha_job.py
```

2. In a second window stop the current leader, i.e. the one that shows ALIVE (after start the leader is sometimes `spark-master` and sometimes `spark-master-2`): `docker stop spark-master` or `docker stop spark-master-2`
3. The job keeps running without interruption. The UI of the stopped master stops responding, and after 1-2 minutes the UI of the other master changes to ALIVE and shows 3 workers and the running application.
4. When the job finishes, start another one (e.g. `smoke_test.py`) through the new leader.
5. `docker start <stopped master>` brings it back as STANDBY.

Return to the base mode:

```
docker compose -f docker-compose.yml -f docker-compose.ha.yml down --remove-orphans
docker compose up -d
```

Limitations: the failure is simulated by stopping a container on a single machine, and ZooKeeper runs as a single instance (production uses three). During the failover (1-2 minutes) new applications cannot be submitted, while running ones are not interrupted.

## Power BI report (Stage 7)

```
docker compose exec spark-client python3 /opt/scripts/export_powerbi.py
```

The script prepares tables for the Power BI model in `data/powerbi/` (Parquet and CSV): airports with hub metrics, routes, delays and cancellations by month, p-hub results and the benchmark. The report has 6 pages: network overview, hub ranking, validation, optimal network (p-hub), delays and cancellations, scaling and HA. Import, model, DAX measures, page layout and control values are described in `docs/powerbi.md` (in Polish), the colour theme is in `powerbi/theme.json`, and the finished report should be saved as `powerbi/airline-hubs.pbix`.

## Stopping

```
docker compose down
```

## Structure

```
docker/        Dockerfile, spark-defaults.conf and spark-defaults-ha.conf (HA mode)
spark/         PySpark jobs (/opt/jobs in the containers)
analysis/      networkx, p-hub median (/opt/analysis in the containers)
scripts/       helper scripts, including data download (/opt/scripts in the containers)
powerbi/       .pbix file
docs/          PDF and presentation materials
data/          data kept outside the repository (/data in the containers): raw/, processed/, gold/, benchmark/, powerbi/
```
