# Raport Power BI (Etap 7)

Raport składa się z 6 stron. Dane przygotowuje skrypt `scripts/export_powerbi.py`, a w Power BI Desktop zostaje już tylko import, model i wizualizacje. Plik raportu zapisz jako `powerbi/airline-hubs.pbix`, a motyw kolorów to `powerbi/theme.json`.

Uwaga: instrukcja nie była uruchamiana w Power BI Desktop (skrypt eksportu i wartości kontrolne sprawdzono na prawdziwych danych). Jeśli któryś krok nie zadziała, zanotuj komunikat błędu.

## 1. Dane

```
docker compose exec spark-client python3 /opt/scripts/export_powerbi.py
```

Wynik trafia do `data/powerbi/`, każda tabela w dwóch formatach: `.parquet` (zalecany, zachowuje typy) i `.csv` (UTF-8, rezerwa). Eksport trwa kilkanaście sekund i można go powtarzać po każdej zmianie w analizie.

| Tabela | Wiersze | Zawartość |
|---|---|---|
| airports | 753 | lotnisko: współrzędne, miary grafu (stopień, PageRank, pośrednictwo), `hub_score`, `hub_rank`, `is_hub`, hub referencyjny, klasa wielkości, opóźnienia |
| routes | 16 213 | trasa kierunkowa: loty, miejsca, pasażerowie, opóźnienia OTP, flaga `in_graph` (>= 52 loty) |
| otp_monthly | 17 791 | opóźnienia i odwołania: miesiąc x przewoźnik x lotnisko wylotu (sumy i liczniki do średnich ważonych) |
| months | 12 | wymiar miesięcy |
| delay_causes | 62 962 | minuty opóźnień wg przyczyny: miesiąc x przewoźnik x lotnisko |
| carriers | 14 | przewoźnicy z nazwami |
| phub_results | 32 | wynik optymalizacji p-hub: jeden wiersz na scenariusz (popyt x alfa x p) |
| phub_assignments | 2 560 | przypisanie każdego z 80 węzłów do huba w scenariuszu |
| phub_hubs | 301 | huby optymalne i rzeczywiste w scenariuszu |
| benchmark | 4 | wynik skalowania: pandas oraz Spark na 2, 4 i 6 rdzeniach |
| benchmark_runs | 10 | wszystkie przebiegi benchmarku (opcjonalnie) |
| sensitivity | 4 | wrażliwość rankingu na próg liczby lotów |

Flagi logiczne są zapisane jako 0 i 1. Kolumny `hub_label`, `hub_class`, `size_label` i `scenario_label` to gotowe etykiety po polsku, do użycia w legendach i slicerach.

## 2. Import do Power BI Desktop

1. Narzędzia główne -> Przekształć dane -> Zarządzaj parametrami -> Nowy parametr: nazwa `DataFolder`, typ Tekst, wartość `C:\Users\User\Desktop\airline-hubs\data\powerbi\` (z ukośnikiem na końcu).
2. Nowe źródło -> Puste zapytanie, nazwa `LoadTable`, w Edytorze zaawansowanym:

```
(name as text) => Parquet.Document(File.Contents(DataFolder & name & ".parquet"))
```

3. Dla każdej tabeli z listy wyżej: Nowe źródło -> Puste zapytanie, w pasku formuły wpisz `=LoadTable("airports")` (i analogicznie pozostałe nazwy), zmień nazwę zapytania na nazwę tabeli.
4. Zamknij i zastosuj.

Gdyby konektor Parquet zgłaszał błąd, użyj wersji CSV: Pobierz dane -> Tekst/CSV, a wcześniej w Plik -> Opcje i ustawienia -> Opcje -> Bieżący plik -> Ustawienia regionalne wybierz „Angielski (Stany Zjednoczone)”, żeby kropka dziesiętna była czytana poprawnie.

Zmiana lokalizacji folderu wymaga tylko edycji parametru `DataFolder`.

## 3. Model

Widok modelu, relacje wiele-do-jednego z pojedynczym kierunkiem filtrowania (strzałka od strony „1” do „wiele”). Power BI wykryje większość sam, sprawdź:

| Z (wiele) | Do (jeden) |
|---|---|
| routes[origin] | airports[iata] |
| otp_monthly[iata] | airports[iata] |
| otp_monthly[carrier] | carriers[carrier] |
| otp_monthly[year_month] | months[year_month] |
| delay_causes[iata] | airports[iata] |
| delay_causes[carrier] | carriers[carrier] |
| delay_causes[year_month] | months[year_month] |
| phub_assignments[scenario] | phub_results[scenario] |
| phub_hubs[scenario] | phub_results[scenario] |

Tabele `benchmark`, `benchmark_runs` i `sensitivity` zostają bez relacji.

Ustawienia kolumn (Widok tabeli lub Narzędzia kolumn):

- `lat` i `lon` w tabelach airports, phub_assignments i phub_hubs: Kategoria danych = Szerokość geograficzna / Długość geograficzna, Podsumowanie = Nie podsumowuj.
- airports[size_label]: Sortuj według kolumny = `size_order`.
- months[month_label]: Sortuj według kolumny = `year_month`.
- benchmark[config]: Sortuj według kolumny = `config_order`.
- Wszystkie kolumny kluczy i flag (`is_hub`, `in_graph`, `p`, `alpha`): Podsumowanie = Nie podsumowuj.

Dodaj pustą tabelę na miary: Wprowadź dane, nazwa `Miary`.

## 4. Miary DAX

Jeśli edytor zgłasza błąd składni, zamień przecinki między argumentami na średniki (zależy od ustawień regionalnych).

Sieć:

```
Lotniska w grafie = CALCULATE(COUNTROWS(airports), airports[in_graph] = 1)
Trasy w grafie = CALCULATE(COUNTROWS(routes), routes[in_graph] = 1)
Loty w sieci = SUM(routes[flights])
Pasażerowie T-100 = SUM(routes[passengers])
```

Walidacja hubów:

```
Huby wykryte = CALCULATE(COUNTROWS(airports), airports[is_hub] = 1)
Huby referencyjne = CALCULATE(COUNTROWS(airports), airports[ref_hub] = 1)
Trafienia = CALCULATE(COUNTROWS(airports), airports[hub_class] = "Wykryty i referencyjny")
Precyzja = DIVIDE([Trafienia], [Huby wykryte])
Czułość = DIVIDE([Trafienia], [Huby referencyjne])
```

Opóźnienia i odwołania:

```
Loty OTP = SUM(otp_monthly[flights])
Odwołania % = DIVIDE(SUM(otp_monthly[cancelled]), SUM(otp_monthly[flights]))
Śr. opóźnienie wylotu = DIVIDE(SUM(otp_monthly[dep_delay_sum]), SUM(otp_monthly[dep_delay_n]))
Śr. opóźnienie przylotu = DIVIDE(SUM(otp_monthly[arr_delay_sum]), SUM(otp_monthly[arr_delay_n]))
Opóźnione 15+ min % = DIVIDE(SUM(otp_monthly[arr_del15]), SUM(otp_monthly[arr_delay_n]))
Minuty opóźnień = SUM(delay_causes[minutes])
Udział przyczyny = DIVIDE([Minuty opóźnień], CALCULATE([Minuty opóźnień], ALL(delay_causes[cause])))
```

Optymalizacja p-hub (miary zwracają wartość tylko dla jednego scenariusza, a przy kilku zaznaczonych slicerach będą puste):

```
Koszt optymalny = IF(COUNTROWS(phub_results) = 1, MAX(phub_results[avg_cost]))
Koszt rzeczywisty = IF(COUNTROWS(phub_results) = 1, MAX(phub_results[real_avg_cost]))
Przewaga optimum = DIVIDE([Koszt rzeczywisty] - [Koszt optymalny], [Koszt optymalny])
```

Formaty: `Odwołania %`, `Opóźnione 15+ min %`, `Precyzja`, `Czułość`, `Udział przyczyny`, `Przewaga optimum` jako procenty, pozostałe jako liczba całkowita lub jedno miejsce po przecinku.

## 5. Motyw

Widok -> Motywy -> Przeglądaj motywy -> `powerbi/theme.json`. Paleta przeszła walidację rozróżnialności (w tym dla osób z zaburzeniami widzenia barw), a kolejność kolorów to: niebieski, pomarańczowy, turkusowy, żółty, różowy, zielony, fioletowy, czerwony. Cztery z nich (pomarańczowy, turkusowy, żółty, różowy) mają na białym tle niski kontrast, więc wykresy w tych kolorach powinny mieć etykiety danych albo tabelę obok.

Zasady dla wszystkich stron: huby zawsze w pierwszym kolorze (niebieski), a „Pozostałe” ręcznie na szary `#C2C2C2` (Formatowanie -> Kolory danych), bo to tło. Bez wykresów z dwiema osiami Y: dwie miary o różnej skali dostają dwa osobne wykresy. Tytuły wizualizacji mówią, co wykres pokazuje.

## 6. Strony

Strony są ułożone tak, jak będziesz o nich opowiadać na prezentacji.

### Strona 1: Przegląd sieci

| Wizualizacja | Pola | Uwagi |
|---|---|---|
| 4 karty | Lotniska w grafie, Trasy w grafie, Loty w sieci, Pasażerowie T-100 | |
| Mapa (bąbelki) | Szerokość = lat, Długość = lon, Rozmiar = strength_flights, Legenda = hub_label, Etykiety = airport_label | Filtr wizualizacji: in_graph = 1. Dodaj do podpowiedzi: hub_rank, degree, betweenness |
| Słupkowy poziomy | Oś = airport_label, Wartość = hub_score (Maksimum) | Filtr: Pierwsze N = 15 wg hub_score |
| Slicer | size_label | |

### Strona 2: Ranking hubów

| Wizualizacja | Pola | Uwagi |
|---|---|---|
| Tabela | hub_rank, airport_label, degree, strength_flights, pagerank, betweenness, hub_score, size_label, ref_carriers | Filtr: is_hub = 1, sortuj po hub_rank |
| Punktowy | X = degree, Y = betweenness, Rozmiar = strength_flights, Szczegóły = airport_label, Legenda = hub_label | Filtr: in_graph = 1 |
| Tabela | sensitivity: min_flights, airports, routes, top_overlap, spearman, top10 | Pokazuje, że ranking jest stabilny przy zmianie progu |

### Strona 3: Walidacja

| Wizualizacja | Pola | Uwagi |
|---|---|---|
| 2 karty | Precyzja, Czułość | |
| Słupkowy | Oś = hub_class, Wartość = liczba airport_label | Filtr: hub_class różne od „Pozostałe” |
| Tabela | airport_label, hub_rank, ref_carriers, strength_flights | Filtr: hub_class = „Wykryty, nie referencyjny” lub „Referencyjny, nie wykryty” |
| Pole tekstowe | Definicja referencji: lotnisko, na którym przewoźnik z grupy głównych ma >= 5% swoich wylotów | Zaznacz, że definicja jest zachowawcza (LAX, PHL, IAD, DCA, LGA i HNL nie spełniają jej, choć są wykryte) |

### Strona 4: Optymalna siatka (p-hub)

Slicery z tabeli phub_results (pojedynczy wybór: Formatowanie -> Kontrolki slicera -> Wybór pojedynczy włączony, bez „Zaznacz wszystko”): demand_label, alpha, p.

| Wizualizacja | Pola | Uwagi |
|---|---|---|
| Mapa | phub_assignments: lat, lon, Legenda = assigned_hub_label, Rozmiar = liczba iata | Obszary obsługi optymalnych hubów |
| Mapa | phub_hubs: lat, lon, Legenda = hub_type, Etykiety = airport_label | Optymalne i rzeczywiste huby |
| 3 karty | Koszt optymalny, Koszt rzeczywisty, Przewaga optimum | |
| Liniowy | Oś = p, Wartości = Koszt optymalny, Koszt rzeczywisty | Format -> Edytuj interakcje: slicer `p` ustaw na „Brak” dla tego wykresu |
| Tabela | phub_results: p, hubs, real_hubs, overlap | |

Uwaga do interpretacji: koszt to średni koszt podróży z uwzględnieniem zniżki alfa na odcinku między hubami, więc nie jest to dosłowna odległość. Wyniki korzystają z popytu modelowego (grawitacyjnego) i z segmentów T-100, a nie z danych O&D.

### Strona 5: Opóźnienia i odwołania

Slicery: carriers[carrier_label], months[month_label], airports[hub_label].

| Wizualizacja | Pola | Uwagi |
|---|---|---|
| 4 karty | Loty OTP, Odwołania %, Śr. opóźnienie wylotu, Śr. opóźnienie przylotu | |
| Liniowy | Oś = months[month_label], Wartość = Śr. opóźnienie wylotu | |
| Liniowy | Oś = months[month_label], Wartość = Odwołania % | Osobny wykres, nie druga oś |
| Słupkowy poziomy | Oś = airport_label, Wartość = Śr. opóźnienie wylotu | Filtr: Loty OTP >= 5000, Pierwsze N = 15 |
| Słupkowy | Oś = airports[hub_label], Wartość = Śr. opóźnienie wylotu | Huby kontra reszta |
| Słupkowy poziomy | Oś = delay_causes[cause], Wartość = Udział przyczyny | |

### Strona 6: Skalowanie i wysoka dostępność

| Wizualizacja | Pola | Uwagi |
|---|---|---|
| Kolumnowy | Oś = benchmark[config], Wartość = seconds (Maksimum) | Czas w sekundach, mniej znaczy lepiej |
| Liniowy | Oś = config, Wartości = speedup, speedup_ideal | Filtr: engine = spark. Linia idealna pokazuje liniowe skalowanie |
| Tabela | config, seconds, speedup, efficiency, vs_pandas | |
| Pole tekstowe | Opis HA: zapasowy master Sparka i ZooKeeper, zatrzymanie lidera w trakcie 3,8-minutowego joba, job zakończył się poprawnie, zapasowy master przejął rolę | Wpisz zmierzony czas przełączenia |

## 7. Wartości kontrolne

Jeśli Twój raport pokazuje inne liczby, sprawdź model, relacje i filtry.

| Miara | Oczekiwana wartość |
|---|---|
| Lotniska w grafie | 658 (wszystkich 753) |
| Trasy w grafie | 7 741 (wszystkich 16 213) |
| Loty w sieci | 8 323 102 |
| Pasażerowie T-100 | 845 228 007 |
| Loty OTP | 7 001 619 |
| Odwołania % | 1,47% (102 876 lotów) |
| Śr. opóźnienie wylotu | 13,56 min |
| Śr. opóźnienie przylotu | 8,50 min |
| Huby wykryte / referencyjne / trafienia | 30 / 22 / 21 |
| Precyzja / Czułość | 0,70 / 0,95 |
| Top 5 wg hub_rank | ORD, DEN, DFW, ATL, CLT |
| Śr. opóźnienie wylotu: huby / pozostałe | 14,23 / 12,48 min |
| Odwołania %: huby / pozostałe | 1,46% / 1,48% |
| Najgorszy miesiąc pod względem opóźnień | lipiec 2025: 21,5 min (odwołania: styczeń 3,0%) |
| Przyczyny opóźnień | Opóźniony samolot 39,2%, Przewoźnik 32,5%, NAS 21,9%, Pogoda 6,4%, Bezpieczeństwo 0,1% |
| p-hub: popyt grawitacyjny, alfa 0,6, p = 5 | koszt optymalny 1196,8, rzeczywisty 1316,7, przewaga 10,0%, huby ATL DFW ORD LAS BWI |
| Benchmark | pandas 26,3 s, Spark 21,8 / 15,3 / 13,8 s, przyspieszenie 1,00 / 1,42 / 1,58 |

## 8. Typowe problemy

- Mapa wymaga internetu (Bing Maps). W Plik -> Opcje -> Zabezpieczenia musi być włączone „Używaj wizualizacji map i map wypełnionych”. Na prezentację przygotuj zrzuty ekranu lub nagranie jako zapas.
- Punkty bez współrzędnych (76 małych lotnisk w grafie, głównie Alaska) nie pojawią się na mapie. To normalne.
- Puste karty p-hub oznaczają, że w slicerach zaznaczono więcej niż jeden scenariusz. Popyt z danych T-100 ma tylko alfa = 0,6.
- Po ponownym uruchomieniu analizy uruchom eksport jeszcze raz i kliknij Odśwież w Power BI.
