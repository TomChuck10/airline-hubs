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

## Huby (Etap 3)

```
docker compose exec spark-client python3 /opt/analysis/hubs.py
```

Moduł buduje graf kierunkowy z tras `gold/routes` o co najmniej 52 lotach rocznych (średnio raz w tygodniu; stała `MIN_FLIGHTS`) i liczy dla każdego lotniska:

- `degree`, `out_degree`, `in_degree`: liczba unikalnych sąsiadów (bez kierunku, wylotowa, przylotowa)
- `strength_flights`, `strength_passengers`: suma lotów i pasażerów wszystkich przylotów i wylotów
- `pagerank`: ważony liczbą lotów
- `betweenness`: pośrednictwo w najkrótszych ścieżkach (liczba skoków); `betweenness_weighted` z wagą odwrotną do liczby lotów
- `hub_score`: średni percentyl czterech metryk (degree, strength_flights, pagerank, betweenness), `hub_rank`: miejsce w rankingu, `is_hub`: pierwsze 30 lotnisk
- `size_class`: large / medium / small / nonhub według udziału w ruchu pasażerskim (progi 1%, 0,25%, 0,05%, wzorowane na kategoriach FAA)
- `ref_hub`, `ref_carriers`: lotnisko, na którym przynajmniej 5% wylotów jednego z dużych przewoźników (AA, DL, UA, WN, AS, B6, NK, F9) to punkt odniesienia do walidacji

Wyniki w `data/gold/hubs/`: `hubs.parquet`, `hubs.csv` (do Power BI) i `sensitivity.csv` (porównanie rankingu dla progów 1, 12, 52 i 365 lotów rocznie).

## Optymalizacja siatki (Etap 4)

```
docker compose exec spark-client python3 /opt/analysis/phub.py
```

Uruchamiaj po `hubs.py` (korzysta z `data/gold/hubs/hubs.parquet`). Czas działania to około minuty.

Model: p-hub median z wielokrotnym przydziałem (UMApHMP). Każda para lotnisk (i, j) leci przez parę hubów (k, m) minimalizującą koszt `d(i,k) + α·d(k,m) + d(m,j)`, a całość minimalizuje koszt ważony popytem. Założenia i parametry (stałe na początku pliku):

- węzły: 80 największych lotnisk (po pasażerach) ze współrzędnymi
- odległości: wielkie koło (haversine) w milach
- α = 0,6: zniżka na odcinku między hubami (analiza wrażliwości dla 0,4 i 0,8)
- p od 3 do 10
- popyt: dwa modele, `gravity` (iloczyn ruchu pasażerskiego lotnisk, bo nie mamy macierzy O&D) oraz `observed` (pasażerowie na odcinkach bezpośrednich z T-100, symetryzowani). Oba są przybliżeniami: ruch lotniska zawiera pasażerów przesiadkowych, a segmenty T-100 nie są popytem początek-cel (do tego trzeba by danych DB1B)
- rozwiązanie: heurystyka (zachłanny start i lokalne przeszukiwanie z zamianami hubów, 4 starty), a poprawność sprawdzana jest przeszukiwaniem wyczerpującym na 25 największych lotniskach (p = 2-4)
- koszt jest wyrażony w milach-ekwiwalentach (odcinek między hubami liczony z mnożnikiem α), więc może być niższy niż koszt sieci bezpośredniej; `cost_vs_direct` to koszt sieci hubowej względem sieci każdy z każdym

Wyniki w `data/gold/phub/`:

- `phub_results.csv` i `.parquet`: dla każdej konfiguracji (demand, alpha, p) koszt, wybrane huby, huby rzeczywiste (top p wg `hub_rank` z Etapu 3), luka kosztu w procentach (`real_gap_pct`) i liczba wspólnych hubów (`overlap`)
- `phub_assignments.csv` i `.parquet`: dla każdej konfiguracji przypisanie lotnisk do najbliższego wybranego hubu (do rysowania połączeń na mapie)

## Benchmark skalowania (Etap 5)

```
docker compose exec spark-client python3 /opt/scripts/run_benchmark.py
```

Ta sama agregacja surowych CSV z OTP (liczba lotów, średnie opóźnienia i odwołania dla trasy i przewoźnika) jest liczona na 1, 2 i 3 workerach (`spark.cores.max` = 2, 4, 6) oraz w pandas (jeden proces). Każda konfiguracja Sparka ma 3 przebiegi, a pierwszy jest odrzucany jako rozruch (JVM, cache plików); najpierw robiony jest jeszcze jeden przebieg rozgrzewkowy. Całość trwa kilkanaście minut. Opcje: `--reps N`, `--skip-pandas`, `--append`.

Wyniki w `data/benchmark/`: `benchmark_results.csv` (wszystkie przebiegi) i `benchmark_summary.csv` (workers, cores, seconds, speedup, efficiency, vs_pandas). Uwaga: surowe CSV są czytane przez współdzielony folder Windows (WSL), więc jeśli przyspieszenie jest małe, wąskim gardłem może być odczyt plików, a nie obliczenia.

## Wysoka dostępność (Etap 6)

Tryb HA to zapasowy master Sparka na ZooKeeperze (plik `docker-compose.ha.yml` nakładany na podstawowy):

```
docker compose down
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d
```

Po około pół minuty: jeden z UI (http://localhost:8080 lub http://localhost:8090) pokazuje mastera w stanie ALIVE, a drugi w stanie STANDBY. To, który jest liderem, zależy od kolejności startu. Żeby nie podawać `-f` przy każdym poleceniu, w PowerShellu można ustawić `$env:COMPOSE_FILE="docker-compose.yml;docker-compose.ha.yml"`.

Scenariusz pokazu:

1. Uruchom długi job (ok. 4-5 minut, co kilka sekund wypisuje iterację):

```
docker compose -f docker-compose.yml -f docker-compose.ha.yml exec spark-client /opt/spark/bin/spark-submit /opt/jobs/ha_job.py
```

2. W drugim oknie zatrzymaj aktualnego lidera, czyli tego z ALIVE (po starcie lider bywa raz `spark-master`, raz `spark-master-2`): `docker stop spark-master` lub `docker stop spark-master-2`
3. Job działa dalej bez przerwy. UI zatrzymanego mastera przestaje odpowiadać, a po 1-2 minutach UI drugiego mastera zmienia stan na ALIVE i pokazuje 3 workery oraz działającą aplikację.
4. Po zakończeniu joba uruchom kolejny (np. `smoke_test.py`) już przez nowego lidera.
5. `docker start <zatrzymany master>` przywraca go jako STANDBY.

Powrót do trybu podstawowego:

```
docker compose -f docker-compose.yml -f docker-compose.ha.yml down --remove-orphans
docker compose up -d
```

Ograniczenia: awaria jest symulowana zatrzymaniem kontenera na jednej maszynie, a ZooKeeper działa w jednej instancji (w produkcji są trzy). Podczas przełączenia (1-2 minuty) nie da się zlecać nowych aplikacji, a już działające nie są przerywane.

## Raport Power BI (Etap 7)

```
docker compose exec spark-client python3 /opt/scripts/export_powerbi.py
```

Skrypt przygotowuje tabele pod model Power BI w `data/powerbi/` (Parquet oraz CSV): lotniska z metrykami hubów, trasy, opóźnienia i odwołania wg miesiąca, wyniki p-hub oraz benchmark. Raport ma 6 stron: przegląd sieci, ranking hubów, walidacja, optymalna siatka (p-hub), opóźnienia i odwołania, skalowanie i HA. Import, model, miary DAX, układ stron i wartości kontrolne opisuje `docs/powerbi.md`, motyw kolorów jest w `powerbi/theme.json`, a gotowy raport zapisuj jako `powerbi/airline-hubs.pbix`.

## Zatrzymanie

```
docker compose down
```

## Struktura

```
docker/        Dockerfile, spark-defaults.conf i spark-defaults-ha.conf (tryb HA)
spark/         joby PySpark (w kontenerach jako /opt/jobs)
analysis/      networkx, p-hub median (w kontenerach jako /opt/analysis)
scripts/       skrypty pomocnicze, m.in. pobieranie danych (w kontenerach jako /opt/scripts)
powerbi/       plik .pbix
docs/          PDF i materiały do prezentacji
data/          dane poza repozytorium (w kontenerach jako /data): raw/, processed/, gold/, benchmark/, powerbi/
```
