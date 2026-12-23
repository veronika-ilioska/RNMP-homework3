# Домашна работа 3 – Apache Spark, MLflow и Kafka

## Подготовка на податоците

`split_diabetes.py` прави стратифицирана поделба на податочното множество BRFSS 2015.

- `data/offline.csv` (80%) – обука и валидација.
- `data/online.csv` (20%) – предвидување во реално време.

Пред поделбата, на секој запис му се доделува уникатен `record_id`.

Во `diabetes_transformations.py` се дефинирани функциите за читање на податоците и трансформација на 21 предиктор во векторот `features`.

## Обука и евалуација

Во `train_validate.ipynb` се тренираат девет кандидати, по три комбинации на хиперпараметри за секој класификатор.

| Класификатор | Прва комбинација | Втора комбинација | Трета комбинација |
| --- | --- | --- | --- |
| Logistic Regression | `regParam=0.001`, `elasticNetParam=0.0` | `regParam=0.01`, `elasticNetParam=0.5` | `regParam=0.05`, `elasticNetParam=1.0` |
| Random Forest | `numTrees=30`, `maxDepth=5` | `numTrees=45`, `maxDepth=8` | `numTrees=60`, `maxDepth=10` |
| Gradient-Boosted Trees | `maxIter=25`, `maxDepth=3` | `maxIter=35`, `maxDepth=5` | `maxIter=45`, `maxDepth=6` |

Податоците од `data/offline.csv` се делат на околу 80% за обука и 20% за валидација. Се користат тежини за справување со нерамномерната распределба на класите.

Најдобриот кандидат се избира според F1-мерката за позитивната класа. Моделот се зачувува во `artifacts/best_model`, а резултатите во `artifacts/results.json`.

## Извршување со Docker

Стартувајте го Docker Desktop и извршете ги командите во Git Bash.

```bash
cd ~/Desktop/hw3-231035
docker build -t hw3-diabetes-spark:local .

MSYS_NO_PATHCONV=1 docker run --rm -p 127.0.0.1:8888:8888 \
  --mount "type=bind,source=$(pwd -W),target=/app" hw3-diabetes-spark:local \
  jupyter lab --ip=0.0.0.0 --port=8888 --allow-root --no-browser
```

Отворете го JupyterLab преку локалната адреса со токен прикажана во терминалот и извршете го `train_validate.ipynb`.

## MLflow

За секој кандидат во MLflow се запишуваат хиперпараметрите и F1-мерката. Најдобриот модел се регистрира како `brfss2015-diabetes-classifier`.

Во нов Git Bash терминал, од истата проектна папка, стартувајте го MLflow.

```bash
MSYS_NO_PATHCONV=1 docker run --rm -p 127.0.0.1:5000:5000 \
  --mount "type=bind,source=$(pwd -W),target=/app" hw3-diabetes-spark:local \
  mlflow server --backend-store-uri sqlite:////app/artifacts/mlflow.db \
  --no-serve-artifacts --host 0.0.0.0
```

Резултатите се достапни на [http://localhost:5000](http://localhost:5000).

## Kafka и Spark Structured Streaming

`produce_health_data.py` ги испраќа записите од `data/online.csv` како JSON во `health_data`. Колоната `Diabetes_binary` се испраќа посебно во `health_data_labels` заедно со `record_id`.

`streaming.py` го вчитува моделот од `artifacts/best_model` и запишува предвидувања во `health_data_predicted`. При првото стартување Spark чита од најраните достапни Kafka записи. При повторно стартување продолжува од позицијата зачувана во `artifacts/online-prediction-checkpoint`.

Kafka Streams ги спојува вистинските и предвидените класи според `record_id` и ја пресметува точноста во реално време. Docker Compose ги поврзува producer-от и Spark со broker-от преку `KAFKA_BOOTSTRAP_SERVERS=kafka:9093`.

| Kafka topic | Содржина |
| --- | --- |
| `health_data` | `record_id` и предикторите |
| `health_data_labels` | `record_id` и вистинската класа `label` |
| `health_data_predicted` | Примениот запис со предвидената класа `prediction` |
| `health_data_accuracy` | Број на споени записи, точни и неточни предвидувања и точност |

### Стартување

По обуката на моделот, извршете ги командите во Git Bash.

```bash
cd ~/Desktop/hw3-231035
bash start_kafka.sh
docker compose up -d --build predictor accuracy
docker compose run --rm producer
```

`start_kafka.sh` ги стартува ZooKeeper и Kafka и ги создава потребните теми. Producer-от ја чита целата датотека `data/online.csv` и паузира 0,1 секунда по секој ред. Испраќањето на сите 50 736 редови трае околу 85 минути.

### Преглед на предвидувањата

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9093 \
  --topic health_data_predicted \
  --from-beginning --max-messages 5
```

### Преглед на точноста

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9093 \
  --topic health_data_accuracy \
  --from-beginning \
  --consumer-property isolation.level=read_committed
```

`Sent records` го прикажува бројот на редови прочитани од CSV-датотеката. За да ја проверите обработката при првото испраќање на целата датотека, следете го полето `matched` во `health_data_accuracy`. Кога сите предвидувања ќе се спојат со вистинските класи, `matched` достигнува 50 736.

Притиснете **Ctrl+C** за да завршите со следењето на точноста.

### Запирање на сервисите

```bash
docker compose --profile stream stop
```
