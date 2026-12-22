# Домашна работа 3 · Apache Spark и MLflow

Папката [data](data/) ги содржи оригиналниот CSV, `offline.csv` за обука и валидација и `online.csv` за предвидување. Скриптата `split_diabetes.py` стандардно ги чита и ги запишува CSV-датотеките во оваа папка.

Во [train_validate.ipynb](train_validate.ipynb) се обуката, валидацијата, споредбата по F1 и зачувувањето на избраниот модел. Во [diabetes_transformations.py](diabetes_transformations.py), `read_diabetes_csv` го чита CSV-от во Spark DataFrame, а `transform_diabetes` ги претвора 21-те предиктори во векторот `features`.

## Обука и избор

Spark го дели `offline.csv` на околу 80% за обука и 20% за валидација. Обуката користи тежини обратно пропорционални на зачестеноста на класите во тренинг-подмножеството. Сите девет кандидати се оценуваат на истото валидациско подмножество со F1 за позитивната класа `Diabetes_binary=1`. `online.csv` може да се обработи со веќе избраниот модел.

| Класификатор | Прва комбинација | Втора комбинација | Трета комбинација |
|---|---|---|---|
| Logistic Regression | `regParam=0.001`, `elasticNetParam=0.0` | `regParam=0.01`, `elasticNetParam=0.5` | `regParam=0.05`, `elasticNetParam=1.0` |
| Random Forest | `numTrees=30`, `maxDepth=5` | `numTrees=45`, `maxDepth=8` | `numTrees=60`, `maxDepth=10` |
| Gradient-Boosted Trees | `maxIter=25`, `maxDepth=3` | `maxIter=35`, `maxDepth=5` | `maxIter=45`, `maxDepth=6` |

## Извршување на notebook-от со Docker од PowerShell

```powershell
$hw3Folder = Join-Path $env:USERPROFILE 'Desktop/hw3-231035'
docker build -t hw3-diabetes-spark:local "$hw3Folder"
docker run --rm -p 127.0.0.1:8888:8888 --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root
```

Отворете ја адресата со `127.0.0.1:8888` и токенот што JupyterLab ги печати во терминалот. Изберете `train_validate.ipynb` и извршете ги ќелиите по ред со **Shift+Enter**. Ќелијата за зачувување го запишува Spark pipeline-от во `artifacts/best_model` и метриките во `artifacts/results.json`. Секое извршување на таа ќелија го зачувува избраниот модел како нова верзија во MLflow.

Истата трансформација може да ја примените врз `online.csv` во друга Spark апликација со активна `SparkSession`.

```python
from diabetes_transformations import read_diabetes_csv, transform_diabetes

online_features = transform_diabetes(read_diabetes_csv(spark, "data/online.csv"))
```

## Извршување од терминал

```powershell
$hw3Folder = Join-Path $env:USERPROFILE 'Desktop/hw3-231035'
docker build -t hw3-diabetes-spark:local "$hw3Folder"
docker run --rm --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local jupyter nbconvert --execute --to notebook --ExecutePreprocessor.timeout=1200 --output-dir=/tmp train_validate.ipynb
docker run --rm --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local python spark_diabetes.py
```

Првата команда го извршува notebook-от и ги зачувува моделот и метриките во `artifacts/`. Втората го вчитува моделот и го прикажува бројот на предвидувања по класа за `data/online.csv`.

Ако треба да ја регенерирате 80/20 поделбата, извршете ја командата подолу пред обуката.

```powershell
docker run --rm --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local python split_diabetes.py
```

## Локален MLflow

Секој кандидат има посебен run со хиперпараметри и F1. Избраниот pipeline е регистриран како `brfss2015-diabetes-classifier`. Во истата PowerShell сесија стартувајте го MLflow и отворете [localhost:5000](http://localhost:5000).

```powershell
docker run --rm -p 127.0.0.1:5000:5000 --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local mlflow server --backend-store-uri sqlite:////app/artifacts/mlflow.db --no-serve-artifacts --host 0.0.0.0 --port 5000
```

## Kafka и Spark Structured Streaming

`split_diabetes.py` доделува `record_id` според позицијата на редот во оригиналното множество пред стратифицираната 80/20 поделба. ID-то служи како Kafka клуч. Обуката користи 21 предиктор, а зачуваниот Spark pipeline го содржи истиот `VectorAssembler` што се применува во потокот.

`start_kafka.sh` го подига ZooKeeper и Kafka со внатрешен и надворешен listener според [оригиналниот Compose од првата домашна](https://github.com/stefanandonov/RNMP_homework1/blob/96fd917ba9aa706031fdfc6b239e9ffd16363bbf/docker-compose.yml). Овој проект користи Kafka 3.9 во ZooKeeper режим, `localhost:9092` од Windows и `kafka:9093` меѓу контејнерите. На Windows, извршете ги командите во Git Bash.

### Стартување на сервисите

Стартувајте го Docker Desktop и обучете го моделот пред да го стартувате Spark потокот. Скриптата ги креира Kafka topics, а producer-от ги праќа записите од `data/online.csv` откако ќе се стартуваат Spark и Kafka Streams.

```bash
cd ~/Desktop/hw3-231035
bash ./start_kafka.sh
docker compose up -d --build predictor accuracy
docker compose run --rm producer
```

`produce_health_data.py` го чита `online.csv` со pandas. Producer-от ја отстранува колоната `Diabetes_binary` пред да го претвори секој ред во посебен JSON запис за `health_data`. За бавно тестирање на 100 записи користете `docker compose run --rm producer --limit 100 --interval 0.1`. Без `--limit` producer-от ја праќа целата датотека.

| Topic | JSON вредност |
|---|---|
| `health_data` | `record_id` и 21 предиктор |
| `health_data_labels` | `record_id` и вистинска класа `label` |
| `health_data_predicted` | Примениот запис и предвидена класа `prediction` |
| `health_data_accuracy` | `matched`, `correct`, `incorrect` и `accuracy` за споените ID-а |

`streaming.py` го вчитува `artifacts/best_model` при старт. Spark ја повикува `process_batch` преку `foreachBatch`. Функцијата го парсира влезниот JSON, го применува зачуваниот pipeline и праќа збогатени JSON записи во `health_data_predicted`. Spark ги зачувува обработените Kafka offsets во `artifacts/online-prediction-checkpoint`. [Документација за интеграцијата](https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html)

Kafka Streams ги спојува предвидувањата со ознаките по `record_id`. Повторно праќање на ист ID го ажурира претходниот запис во спојувањето. Точноста се пресметува врз споените редови од `online.csv`. [Документација за KTable спојувања и агрегации](https://kafka.apache.org/39/streams/developer-guide/dsl-api/)

### Преглед на предвидувањата и точноста

Во Git Bash, од проектната папка, прочитајте ги првите пет пораки од `health_data_predicted`. Секоја порака ги содржи `record_id`, предикторите и `prediction`.

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9093 \
  --topic health_data_predicted \
  --from-beginning --max-messages 5
```

За да ги следите ажурирањата на точноста од `health_data_accuracy`, извршете ја следната команда. Последната прикажана порака ги содржи тековните `matched`, `correct`, `incorrect` и `accuracy`. Притиснете **Ctrl+C** за да завршите со следењето.

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9093 \
  --topic health_data_accuracy \
  --from-beginning --consumer-property isolation.level=read_committed
```

За да ги следите логовите од двете апликации, користете ја следната команда.

```bash
docker compose logs -f predictor accuracy
```

За да ги запрете апликациите и инфраструктурата, извршете `docker compose stop`.
