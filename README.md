# needle-in-haystack

Real-time credit card fraud detection: transactions stream through Kafka and are scored by a Python model service. The pipeline also runs on a local Kubernetes cluster, with Prometheus and Grafana monitoring and a data drift check.

**Result so far:** on 56,962 unseen transactions, the model caught 53 of 75 frauds with 3 false alarms.

**Built with:** Python, Java, Spring Boot, Kafka, XGBoost, scikit-learn, MLflow, FastAPI, Docker, Kubernetes, k6, Prometheus, Grafana, GitHub Actions

## Progress

- [x] Baseline model (logistic regression)
- [x] Better model (random forest and XGBoost, tracked in MLflow)
- [x] Scoring API (FastAPI, with tests, Docker and CI)
- [x] Kafka streaming (Spring Boot producer, Python consumer, retries and dead-letter topic)
- [x] Local Kubernetes deployment (health checks, scaling and load test)
- [x] Monitoring (Prometheus, Grafana and a drift check)

## Run it

The trained model is included, so you don't need the dataset to try the API.

```bash
docker compose up --build   # starts the API, Kafka and the consumer
```

Then open http://127.0.0.1:8000/docs to try the API in the browser.

| Endpoint      | What it does                                                  |
| ------------- | ------------------------------------------------------------- |
| `GET /health` | Checks that the service is up                                 |
| `POST /score` | Takes `V1`-`V28` and `Amount`, returns `score` and `is_fraud` |

## Streaming

```mermaid
flowchart LR
    P[Spring Boot producer] --> T[[transactions]]
    T --> C[Python consumer]
    C <-->|POST /score| A[FastAPI and XGBoost]
    C -->|flagged| AL[[alerts]]
    C -->|failed| D[[transactions.DLT]]
```

The producer replays the test transactions, so it needs `data/test.csv`. Create it first by following [Train it yourself](#train-it-yourself) up to `python training/split.py`. Then, with `docker compose up` running:

```bash
docker compose run --rm --build producer   # sends all 56,962 test transactions
docker compose logs -f consumer            # alerts and progress
```

Replaying the full test set published 56 alerts, matching the model's offline results, with nothing on the dead-letter topic.

To send fewer rows, set `REPLAY_LIMIT`. The first fraud is at row 1,868, so small runs raise no alerts.

**Failure handling**

- Unreadable or rejected (4xx) messages go straight to `transactions.DLT`, with the reason in an `error` header.
- Temporary errors are retried after 1, 2 and 4 seconds. If the API is still unreachable, the consumer exits without marking the message done, and reads it again after restarting.
- Other repeated server errors go to the dead-letter topic.
- Delivery is at-least-once, so an alert can be repeated after a restart.

## Kubernetes

The same pipeline on a local [minikube](https://minikube.sigs.k8s.io/) cluster. The manifests are in `k8s/`. The producer needs `data/test.csv`, as above.

```bash
minikube start --cpus=4
minikube image build -t needle-api:local .
minikube image build -t needle-consumer:local ./consumer
minikube image build -t needle-producer:local ./producer
kubectl apply -f k8s/api.yaml -f k8s/kafka.yaml -f k8s/consumer.yaml
```

Once `kubectl get pods` shows everything running (the consumer may restart until the topics exist), replay the test set:

```bash
minikube cp data/test.csv minikube:/data/test.csv
minikube ssh "sudo chmod 644 /data/test.csv"
kubectl apply -f k8s/producer.yaml
kubectl logs -f deploy/consumer
```

To open the API docs at http://127.0.0.1:8000/docs, run `kubectl port-forward service/api 8000:8000`.

### Load test

`kubectl apply -f k8s/loadtest.yaml` sends requests to `/score` with 20 virtual users for one minute, from inside the cluster.

| API pods | Requests per second | Average response | 95th percentile | Failures |
| -------- | ------------------- | ---------------- | --------------- | -------- |
| 1        | 541                 | 36.9 ms          | 55.0 ms         | 0        |
| 3        | 1,384               | 14.4 ms          | 27.9 ms         | 0        |

### Pipeline throughput

`bash k8s/drain-test.sh <consumers>` queues the full test set, then times how fast the consumers clear it. With 3 API pods:

| Consumers | Transactions per second |
| --------- | ----------------------- |
| 1         | 480                     |
| 3         | 789                     |

Each consumer waits for one score before sending the next, so the consumers limit the pipeline before the API does. Going from 1 to 3 gave 1.6 times the speed, not 3. Likely causes are shared CPU or uneven routing to API pods, which I have not measured. Concurrent or batch scoring in the consumer would be the next thing to try.

These are single runs on one laptop (4 CPUs for the cluster), useful for comparison rather than as production capacity.

## Monitoring

The API and consumer expose Prometheus metrics: request rate and latency, fraud scores, messages by outcome, retries and consumer lag.

![Grafana dashboard while 3 consumers clear the test set](docs/dashboard.png)

_3 consumers and 1 API pod clearing the full test set._

To add Prometheus and Grafana to the cluster:

```bash
kubectl create configmap grafana-dashboard --from-file=k8s/dashboard.json
kubectl apply -f k8s/monitoring.yaml
kubectl port-forward service/grafana 3000:3000
```

Then open http://localhost:3000/d/needle. No login is needed, which is only suitable for a local cluster.

## Data drift

`python training/drift.py` checks whether newer data still looks like what the model learned from, using the Population Stability Index (PSI). Under 0.1 is usually read as stable, and 0.25 or more as a major shift. It needs the files in `data/`.

| Test set compared with             | Result                             |
| ---------------------------------- | ---------------------------------- |
| Training data, column by column    | 13 stable, 9 moderate, 7 major     |
| Validation data, model scores      | PSI 0.005 (stable)                 |
| Validation data, share flagged     | 0.077% then, 0.098% in the test set |

Many inputs shifted, but the model's scores did not, and it performed well on the test set. The data covers only two days, so part of the shift may be time of day. I have not tested that.

## Results

Only about 0.17% of transactions are fraud, so a model that flags nothing would be over 99.8% accurate. I use precision, recall and PR-AUC instead.

**Final model on the test set (75 frauds)**

| Model                          | Precision | Recall | PR-AUC | Caught | False alarms |
| ------------------------------ | --------- | ------ | ------ | ------ | ------------ |
| Logistic regression (baseline) | 0.736     | 0.520  | 0.696  | 39     | 14           |
| XGBoost (final)                | 0.946     | 0.707  | 0.791  | 53     | 3            |

The baseline uses the default 0.5 threshold. XGBoost uses 0.705, tuned for best F1 on the validation set.

**Model comparison on the validation set (57 frauds, threshold 0.5)**

| Model               | Precision | Recall | PR-AUC |
| ------------------- | --------- | ------ | ------ |
| Logistic regression | 0.659     | 0.474  | 0.651  |
| Random forest       | 0.951     | 0.684  | 0.773  |
| XGBoost             | 0.857     | 0.737  | 0.781  |

## Decisions

- **Split by time, not at random.** The model is always scored on transactions later than those it learned from, as it would be in production.
- **Test set kept for final scores.** The model and threshold were chosen on validation only.
- **No class weighting.** It raised logistic regression's PR-AUC to 0.772, but with far more false alarms at 0.5. It made little difference to the tree models.
- **XGBoost over random forest.** They were nearly tied on validation. Both beat the baseline, likely because trees can learn combinations of columns.

## Limitations

- With only 75 frauds in the test set, small differences between models may be noise.
- `V1`-`V28` are anonymized, so it's hard to explain a prediction in plain terms.
- The drift check runs on demand against a file, not on the live stream.
- There are no alerting rules, and Prometheus history is lost when its pod restarts.

## Train it yourself

Download `creditcard.csv` from the [ULB credit card fraud dataset](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud) into the repo folder. Then, from that folder:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements/dev.txt

python training/split.py        # writes data/train.csv, val.csv, test.csv
python training/train.py        # trains the baseline
python training/track.py        # runs the experiments and logs them to MLflow
python training/save_model.py   # saves the final model and threshold to model/

mlflow ui --backend-store-uri sqlite:///mlflow.db   # browse the runs
uvicorn app:app --reload                            # run the API without Docker
pytest                                              # run the tests
```

On a Mac, XGBoost may need `brew install libomp`.

<details>
<summary>Data split and exploration</summary>

| Split      | Share      | Rows    | Frauds |
| ---------- | ---------- | ------- | ------ |
| Train      | oldest 60% | 170,882 | 360    |
| Validation | next 20%   | 56,963  | 57     |
| Test       | newest 20% | 56,962  | 75     |

There are no missing values. The 1,081 duplicate rows are kept.

Fraud patterns, from the training set only (`python training/explore.py`):

- The median fraud amount is lower than the legitimate one (11.39 vs 21.90), but the mean is higher (111.58 vs 87.29).
- `V17`, `V14` and `V12` averages are far lower for fraud (6 to 9 standard deviations). `V11` is higher.
- These compare averages, so individual frauds can still look ordinary.

</details>

## Layout

| Path        | Contents                                         |
| ----------- | ------------------------------------------------ |
| `app.py`    | Scoring API                                      |
| `producer/` | Spring Boot replay of test transactions          |
| `consumer/` | Scores transactions and publishes alerts         |
| `k8s/`      | Kubernetes manifests, load tests and dashboard   |
| `training/` | Split, experiments, model saving and drift check |
| `model/`    | Saved model and threshold, used by the API       |
| `tests/`    | API, consumer and drift tests                    |
| `data/`     | Generated splits (not committed)                 |
| `docs/`     | Images used in this README                       |
