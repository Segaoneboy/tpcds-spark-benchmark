# TPC-DS Spark Storage Benchmark (`tpcds-spark-benchmark`)

Исследовательский проект по сравнительному анализу эффективности форматов хранения данных (**Parquet**, **ORC**, **Avro**, **CSV.GZ**) и степени сжатия под аналитической нагрузкой в Apache Spark.

## Результаты

Таблица `store_sales`, TPC-DS SF=5, 14,4 млн строк. Раскладка large (1 файл), медиана трёх запусков.

| Формат | Объём, МиБ | Partitions | Q1, с | Q2, с* | Q3, с* |
|---|---|---|---|---|---|
| Parquet (Snappy) | 642,1 | 6 | 4,2 | 1,2 | 49,5 |
| ORC (Snappy) | 544,6 | 5 | 8,7 | 1,3 | 44,7 |
| Avro (Snappy) | 860,0 | 7 | 19,1 | 12,3 | 60,7 |
| CSV | 1876,0 | 15 | 36,4 | 15,6 | 63,3 |
| CSV.GZ | 629,5 | 1 | 67,6 | 33,9 | 124,8 |

\* Q2 и Q3 — оценка полного времени по меткам, см. ниже.

![Q2 и Q3](results/charts/05_q2_q3_comparison.png)

Все 10 вариантов и Q4: [t59_summary_statistics.csv](results/final/t59_summary_statistics.csv), [e2e_times_from_timestamps.csv](results/final/e2e_times_from_timestamps.csv).

## Важно: время Q2–Q4

В опубликованном прогоне (`application_1795017174086_0003`) `exec_time_sec` для Q2–Q4 **занижено**. Скрипт вызывал `df_res.rdd.getNumPartitions()` до старта таймера, а для запросов с `ORDER BY` это уже запускает чтение и агрегацию. Q1 не содержит `ORDER BY` и измерен корректно.

- Сырые данные (`results/raw_metrics/`, `results/final/results.csv`) оставлены без изменений.
- Полное время восстановлено скриптом `scripts/w5_recover_e2e_times.py` как интервал между соседними метками времени. Это оценка сверху: в неё входит служебная работа между запросами. На Q1 интервал отличается от таймера на 0,07–0,27 с.
- В `scripts/w3_run_benchmarks.py` порядок вызовов исправлен. После исправления бенчмарк повторно не запускался.

## Ограничения

- Один стенд, SF=5, три измеряемых запуска на вариант.
- Раскладки small и large отличаются не только числом файлов: `repartition(16)` перемешивает строки, `coalesce(1)` нет. Разницу в сжатии нельзя отнести только к размеру файла.
- Время записи включает чтение из PostgreSQL по JDBC; при `coalesce(1)` оно выполняется в одной задаче.
- Накладные расходы планировщика отдельно не измерялись.

## Запуск

Нужны Linux, PostgreSQL, HDFS, YARN и Spark 3.5.4 (`spark3-submit`).

```bash
pip install -r requirements.txt
cp configs/env.example.sh configs/env.local.sh        # указать свои параметры
bash scripts/t10_generate_tpcds.sh                    # генерация и загрузка в PostgreSQL
bash scripts/run_spark.sh scripts/w2_etl_formats.py   # 10 наборов данных в HDFS
bash scripts/run_spark.sh scripts/t29_validate_integrity.py  # сверка с PostgreSQL
bash scripts/run_spark.sh scripts/w3_run_benchmarks.py       # замеры Q1–Q4
python scripts/w5_recover_e2e_times.py                # полное время по меткам
python scripts/w4_generate_deliverables.py            # таблицы и графики
```

Версия Scala у `spark-avro` должна совпадать со сборкой Spark. В репозитории лежит вариант для 2.12; для 2.13 положите свой jar в `jars/` или задайте `SPARK_AVRO_JAR`.

## Структура гит-репозитория проекта
```
tpcds-spark-benchmark/    
├── README.md                           
├── requirements.txt                    
│  
├── sql/                                 
│   ├── validation/                    # Проверочные запросы (COUNT, SUM, null-checks)  
│   └── workloads/                     # Зачетные запросы по 4 видам нагрузки  
│  
├── scripts/                             
│  
├── data/                              # Локальные/HDFS директории данных  
│   ├── raw/                           # Исходные .dat файлы от генератора TPC-DS  
│   ├── small/                         # Мелкие файлы  
│   │   ├── parquet/  
│   │   ├── orc/  
│   │   ├── avro/  
│   │   └── csv_gz/  
│   └── large/                         # Оптимальные крупные блоки  
│       ├── parquet/  
│       ├── orc/  
│       ├── avro/  
│       └── csv_gz/  
│  
├── results/                           # Результаты замеров и сырые логи  
│   ├── raw_metrics/                   # Выгрузки метрик в формате CSV/JSON после каждого прогона  
│   ├── aggregated/                    # Сводная таблица (summary) с расчетом медианы и IQR  
│   └── figures/                       # Сгенерированные графики (время, I/O, размер)  
│  
├── plans/                             # Планы выполнения запросов Spark (Explain DAG)  
│   ├── physical_plans/                # Текстовые дампы df.explain(mode="formatted")  
│   └── spark_ui_screenshots/          # Скриншоты DAG и стадий из Spark UI (порт 4040/18080)  
│  
├── logs/                              # Event logs и системные логи  
│   ├── spark_events/                  # Каталог для spark.eventLog.dir (история для History Server)  
│   └── app_runs/                      # Консольные логи запуска скриптов (.log)  
│  
├── docs/                              
│   ├── report/                         
│   └── presentation/                  
```

## Соглашение по неймингу файлов
- все файлы именуются строго в нижнем регистре в нотации snake_case.

1) SQL-запросы (sql/workloads): <workload_id>_<short_desc>.sql

2) Файлы результатов (results/raw_metrics/): run_<scenario>_<format>_<workload_id>_<timestamp>.csv
Поля в CSV: ```run_id, scenario, format, query_id, iteration, run_type(cold/warm), wall_time_ms, cpu_time_ms, input_bytes_read, shuffle_bytes, task_count```

3) Текстовые планы запросов (plans/physical_plans/): plan_<scenario>_<format>_<workload_id>.txt  

4) Event Logs Spark (logs/spark_events/): В конфигурации Spark настраивается стандартный логгер:
```
spark.conf.set("spark.eventLog.enabled", "true")
spark.conf.set("spark.eventLog.dir", "/path/to/tpcds-spark-benchmark/logs/spark_events")
```
Spark автоматически сохраняет файлы в формате app-<timestamp>-<app_id>.

5) Итоговый отчет по практика: лучшим способом будет сохранить итоговый отчет по проделанной работе и презентацию на гитхаб docs/

## Версионирование 
Стандартная схема: ``` VMajor.Minor.Patch```  

## Git-репозиторий
1) Ветки  
main - стабильные скрипты, метрики и финальные версии отчета
feat/<task_name> - рабочая ветка со всеми задачами.
2) .gitignore 
Закидывать в гит игнор все тяжелые файлы: данные тестов
В .gitignore попадает директория data
```
*.dat, *.parquet,*.orc,*.avro,*.gz
.venv/ 
```

