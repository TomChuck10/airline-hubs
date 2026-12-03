# airline-hubs

Optymalizacja siatki połączeń i identyfikacja węzłów przesiadkowych (hubów) w sieci linii lotniczych.

Stack: Apache Spark (PySpark, klaster standalone w Dockerze), Python (networkx, OR-Tools), Power BI Desktop.

## Wymagania

- Docker Desktop z WSL2
- około 16 GB RAM dla Dockera (zalecane 20-24 GB w `.wslconfig`)
- około 4 GB wolnego miejsca na dane za jeden rok

## Uruchomienie klastra

```
docker compose build
docker compose up -d
```

- Spark Master UI: http://localhost:8080 (powinien pokazać 3 workery w stanie ALIVE)
- Worker UI: http://localhost:8081, 8082, 8083
- Driver UI (podczas działania joba): http://localhost:4040

Test klastra:

```
docker compose exec spark-client /opt/spark/bin/spark-submit /opt/jobs/smoke_test.py
```

## Dane

Źródła: BTS On-Time Performance (loty krajowe USA), BTS T-100 Segment (pasażerowie, miejsca, loty) oraz tabela lotnisk OpenFlights (współrzędne).

1. Pobranie OTP i lotnisk (domyślnie rok 2025, kolejne lata przez `--years`):

```
docker compose exec spark-client python3 /opt/scripts/download_data.py --years 2025
```

Pliki trafiają do `data/raw/otp/` i `data/raw/airports/`. Istniejące pliki są pomijane, `--force` pobiera ponownie, `--months 1 2 3` ogranicza zakres miesięcy.

2. T-100 Segment pobierz ręcznie z BTS:
   - strona tabel (baza Air Carrier Statistics, All Carriers): https://transtats.bts.gov/Tables.asp?QO_VQ=EEE
   - wiersz **T-100 Domestic Segment (All Carriers)**, link Download, albo bezpośrednio: https://transtats.bts.gov/DL_SelectFields.aspx?gnoyr_VQ=GEE&QO_fu146_anzr=Nv4%20Pn44vr45
   - Filter Year: 2025, Filter Period: All Months
   - pola: Year, Month, UniqueCarrier, Origin, Dest, DepPerformed, Seats, Passengers, Distance oraz Class (jeśli jest); pozostałe odznacz
   - rozpakowany plik CSV (np. `T_T100D_SEGMENT_ALL_CARRIER.csv`) zapisz w `data/raw/t100/`

3. Konwersja do Parquet:

```
docker compose exec spark-client /opt/spark/bin/spark-submit /opt/jobs/ingest.py
```

Wynik: `data/processed/otp`, `data/processed/airports`, `data/processed/t100` (T-100 jest pomijany, jeśli nie ma plików).

## Warstwa gold

```
docker compose exec spark-client /opt/spark/bin/spark-submit /opt/jobs/build_gold.py
```

Wynik w `data/gold/`:

- `routes`: trasy kierunkowe (origin, dest) z danymi z T-100 (loty, miejsca, pasażerowie, współczynnik wypełnienia; tylko ruch rozkładowy pasażerski, Class = F) i OTP (liczba lotów, odsetek odwołań, średnie opóźnienia). Kolumna `flights` to loty z T-100, a dla tras występujących tylko w OTP loty z OTP; `has_t100` i `has_otp` pokazują źródło.
- `airports`: lotniska z współrzędnymi, stopniem (`degree`: liczba unikalnych sąsiadów, także `out_degree` i `in_degree`), ruchem (loty, pasażerowie) oraz średnim opóźnieniem wylotów i odsetkiem odwołań.

Na końcu job wypisuje liczbę tras, pokrycie źródeł oraz 15 lotnisk o największym stopniu i ruchu pasażerskim (dobra kontrola: na górze powinny być ATL, ORD, DFW, DEN).

## Zatrzymanie

```
docker compose down
```

## Struktura

```
docker/        Dockerfile i spark-defaults.conf
spark/         joby PySpark (w kontenerach jako /opt/jobs)
analysis/      networkx, p-hub median (w kontenerach jako /opt/analysis)
scripts/       skrypty pomocnicze, m.in. pobieranie danych (w kontenerach jako /opt/scripts)
powerbi/       plik .pbix
docs/          PDF i materiały do prezentacji
data/          dane poza repozytorium (w kontenerach jako /data): raw/, processed/, gold/
```
