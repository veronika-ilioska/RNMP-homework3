# Домашна работа 3 · Apache Spark и MLflow

Во [train_validate.ipynb](train_validate.ipynb) се обуката, валидацијата, споредбата по F1 и зачувувањето на избраниот модел. Во [diabetes_transformations.py](diabetes_transformations.py) е функцијата `transform_diabetes`, која ги чита `offline.csv` и `online.csv` со иста шема и ги претвора 21-те предиктори во Spark векторот `features`.

## Обука и избор

Spark го дели `offline.csv` на околу 80% за обука и 20% за валидација со `seed=42`. Обуката користи тежини обратно пропорционални на зачестеноста на класите во тренинг-подмножеството. Сите шест кандидати се оценуваат на истото валидациско подмножество со F1 за позитивната класа `Diabetes_binary=1`. `online.csv` се користи за предвидување со веќе избраниот модел.

| Класификатор | Прва комбинација | Втора комбинација |
|---|---|---|
| Logistic Regression | `regParam=0.001`, `elasticNetParam=0.0` | `regParam=0.01`, `elasticNetParam=0.5` |
| Random Forest | `numTrees=30`, `maxDepth=5` | `numTrees=45`, `maxDepth=8` |
| Gradient-Boosted Trees | `maxIter=25`, `maxDepth=3` | `maxIter=35`, `maxDepth=5` |

## Извршување на notebook-от со Docker од PowerShell

```powershell
$hw3Folder = Join-Path $env:USERPROFILE 'Desktop/hw3-231035'
docker build -t hw3-diabetes-spark:local "$hw3Folder"
docker run --rm -p 127.0.0.1:8888:8888 --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root
```

Отворете ја адресата со `127.0.0.1:8888` и токенот што JupyterLab ги печати во терминалот. Изберете `train_validate.ipynb` и извршете ги ќелиите по ред со **Shift+Enter**. Ќелијата за зачувување го запишува Spark pipeline-от во `artifacts/best_model` и метриките во `artifacts/results.json`. Секое извршување на таа ќелија го зачувува избраниот модел како нова верзија во MLflow.

Во чекор 8 notebook-от ја применува истата трансформација врз `online.csv`. Функцијата може да ја повикате и во друга Spark апликација со активна `SparkSession`.

```python
from diabetes_transformations import transform_diabetes

online_features = transform_diabetes(spark, "online.csv")
```

## Извршување од терминал

```powershell
docker run --rm --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local python spark_diabetes.py train
docker run --rm --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local python spark_diabetes.py predict
```

`train` го извршува notebook-от. `predict` го вчитува зачуваниот pipeline и го прикажува бројот на предвидувања по класа за `online.csv`. За други влезни патеки може да се користат `train --offline <path>` и `predict --online <path>`.

## Локален MLflow

Секој кандидат има посебен run со параметри, F1, precision, recall и броеви од матрицата на конфузија. Избраниот pipeline е регистриран како `brfss2015-diabetes-classifier`. Во истата PowerShell сесија стартувајте го MLflow и отворете [localhost:5000](http://localhost:5000).

```powershell
docker run --rm -p 127.0.0.1:5000:5000 --mount "type=bind,source=$hw3Folder,target=/app" hw3-diabetes-spark:local mlflow server --backend-store-uri sqlite:////app/artifacts/mlflow.db --no-serve-artifacts --host 0.0.0.0 --port 5000
```
