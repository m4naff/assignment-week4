# Həftə 4 — Etibarsız API-dən idempotent pipeline

Tələbə ID-si **M2026201217**, generator ID-si **2026201217**, qrup **M656a**. **Mənaf Əhmədov** · Qəbələ · 4 sensor (S33-1 – S33-4). API-nin xəta ehtimalı 22%-dir.

## API kəşfi

3 noyabr 2026 üçün 4 × 24 = **96 ölçü** alındı. `per_page=20` ilə ilk dörd səhifənin hərəsində 20, beşincidə 16 ölçü vardı. Altıncı səhifə boş idi. Kəşf zamanı 7 sorğuda 200 və 503 cavabları gəldi. [Terminal çıxışı](screenshots/01-api.png)

## Extract, Transform və Load

| Mərhələ | Nəticə |
| --- | --- |
| Extract | `date`, `page` və `per_page` ilə HTTP GET. Hər səhifənin JSON cavabı `bronze/<tarix>/page_<n>.json` formasında saxlanılır. |
| Silver | `silver/day=<tarix>/readings.parquet` faylında `ts` timestamp, `day` date32 və ölçülər float64 tipindədir. Eyni sensor və saat üzrə eyni dəyərlər bir dəfə saxlanılır. |
| Gold | Hər `(sensor, day)` üçün orta temperatur, maksimum PM2.5 və `PM2.5 > 35` olan saatların sayı hesablanır. Göstəricilər `gold/warehouse.sqlite3` bazasındakı `daily_sensor` cədvəlinə yazılır. |

HTTP timeout **3 saniyədir**. İlkin sorğudan sonra hər səhifə üçün ən çox **5** təkrar cəhd edilir. Müvəqqəti status və əlaqə xətalarında 0,4 saniyədən başlayan eksponensial backoff tətbiq olunur. Backoff 8 saniyədə məhdudlaşır. Serverin `Retry-After` dəyəri daha böyükdürsə, həmin dəyər götürülür. Ondan sonra **0–0,25 saniyə** jitter əlavə olunur. [Retry kodu](src/retry.py)

## İdempotentlik

Eyni **2026-11-03** tarixi iki dəfə işləndi. `PRIMARY KEY (sensor, day)` və `ON CONFLICT … DO UPDATE` hər təkrar icrada eyni günlük sətirləri yeniləyir.

| İcra | Əvvəl `COUNT(*)` | Sonra `COUNT(*)` | Günlük sətir |
| --- | ---: | ---: | ---: |
| `cli-first` | 0 | 4 | 4 |
| `cli-repeat` | 4 | 4 | 4 |

Həmin gün Airflow ilə yenidən işləndikdə bütün Gold cədvəlindəki say **12 → 12** qaldı. [İlk icra](logs/pipeline.log#L12) · [Təkrar icra](logs/pipeline.log#L20) · [Airflow təkrarı](logs/pipeline.log#L52) · [Terminal görüntüsü](screenshots/02-idempotentlik.png)

## Airflow backfill

`week4_2026201217` DAG-ı `extract → transform → load` ardıcıllığında işləyir. Hər task `{{ ds }}` ilə eyni məntiqi günü alır. Task üçün 15 saniyə gecikmə ilə maksimum 2 retry təyin edilib.

**2026-11-01 – 2026-11-07** aralığına CLI backfill tətbiq edildi. Airflow metadata bazasında **7 DAG run və 21 task** uğurludur. Silver-də **672 ölçü**, yekun Gold-da **28 sətir** ayrıca yoxlanıldı. [Qraf görüntüsü](screenshots/03-airflow-graph.jpg) · [Yeddi uğurlu run](screenshots/04-airflow-backfill.jpg) · [Extract taskının logu](screenshots/05-airflow-task-log.jpg)

## Log göstəriciləri

Bu cədvəl iki CLI icrasının və yeddi Airflow run-ının yekunudur. API kəşfi ayrıca aparılıb.

| Göstərici | Ölçülmüş qiymət |
| --- | ---: |
| Bütün HTTP cəhdləri | 57 |
| Status `200` | 45 |
| Status `429` | 4 |
| Status `503` | 8 |
| Təkrar HTTP cəhdləri | 12 |
| Ən uzun fasilə | 2.223 s |

Ən uzun fasilə 2026-11-03 tarixinin 1 nömrəli səhifəsində HTTP 429 cavabından sonra qeydə alındı. [Log və yekun göstəricilər](logs/pipeline.log)

### PM2.5 həddini ən çox aşan sensorlar

| Sensor | Tarix | 35-dən yuxarı saatlar | Maksimum PM2.5 | Orta temperatur (°C) |
| --- | --- | ---: | ---: | ---: |
| S33-3 | 2026-11-05 | 9 | 49.3 | 11.6833 |

## Sınanan məsləhətlər

- `curl -D` başlıqlarında 503 cavabının HTML, uğurlu 200 cavabının isə JSON olduğunu gördüm. Buna görə JSON oxunmazdan əvvəl status yoxlanılır.
- `jq -c '.items[0]'` ilə ilk ölçünü seçdim. Sensor, şəhər, tarix, temperatur və PM2.5 sahələrini bütün cavabı çap etmədən yoxlamaq mümkün oldu.

## Təkrar icra və müdafiə

Python 3.12 ilə layihənin kökündə iki terminal açılır. Birinci terminalda mock API başladılır.

```bash
python mock_api_w4.py 2026201217
```

İkinci terminalda pipeline, sonra isə Airflow işə salınır.

```bash
python -m pip install -r requirements-airflow.txt
python -m src.run 2026-11-03 --run-id cli-first
python -m src.run 2026-11-03 --run-id cli-repeat

export AIRFLOW_HOME="$PWD/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
airflow db migrate
airflow dags backfill week4_2026201217 --start-date 2026-11-01 --end-date 2026-11-07
airflow dags list-runs -d week4_2026201217
python -m src.summary
```

Müdafiədə retry parametrini ayrıca `--max-retries` və ya `--base-delay` ilə dəyişmək olar. HTTP statusları mock API-də təsadüfi seçilir, buna görə yeni icrada retry sayı və vaxtlar dəyişə bilər. Eyni ID və tarix üçün ölçülər və Gold nəticələri təkrarlana bilir.

```bash
python -m src.run 2026-11-03 --run-id mudafie --max-retries 2 --base-delay 0.8
```
