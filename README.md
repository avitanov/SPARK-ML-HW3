# Streaming Health Data Classification (Spark ML + Kafka)

## Overview
Овој проект опфаќа **offline** фаза за тренирање и евалуација на ML модели со **Spark ML**, и **online** фаза за **real-time предвидување** преку **Kafka + Spark Structured Streaming**.

---

## Offline Phase (Training & Evaluation)

### 1) Data Split
- Датасетот е поделен во сооднос **80:20** (train:test).
- Во рамки на **train** множеството се прави дополнителна поделба **80:20**, каде **20% служи за валидација**.

### 2) Feature Engineering (VectorAssembler)
Spark ML моделите како влез примаат само две колони:
- `features`
- `label`

Поради тоа се користи **VectorAssembler** кој ги зема избраните feature колони и ги спојува во една колона `features`, каде секој ред содржи **векторска репрезентација од нумерички вредности** што се користи за тренирање.

### 3) Models
За тренирање се избрани следните модели:
- `RandomForestClassifier`
- `DecisionTreeClassifier`
- `LogisticRegression`

За моделите базирани на дрва (Tree-based) се користи:
- `seed = 42`  
со цел секогаш да започнат со ист начин на тренирање и резултатите да бидат репродуцибилни.

### 4) Cross-Validation
- Се користи **k-fold cross validation со k = 3**.
- Според F1-score, **сите модели имаат приближно исти резултати**, но **LogisticRegression** има **мала предност** (нијанса повисок F1-score).

---

## Online Phase (Real-time Inference)

### 1) Data Ingestion
- Во online фазата, податоци се испраќаат на секои **400–800ms**.
- Spark апликацијата **конзумира од Kafka topic: `health_data`**.

### 2) Structured Streaming Setup
- Се креира **Spark session**.
- Се поставува `writeStream`, кој за **секој micro-batch** што пристигнува во Spark ја повикува функцијата `process`.

### 3) Batch Processing Function (`process`)
Во `process` функцијата се извршуваат следните чекори:
1. **VectorAssembler** прави трансформација на влезните колони во `features`.
2. **Моделот врши предвидување** (`prediction`).
3. Се селектираат само потребните колони (пример: `prediction`, `label`, timestamp или други релевантни атрибути).
4. Податоците се трансформираат во **Kafka key-value формат**.
5. Резултатите се испраќаат назад во Kafka (topic за предвидувања / downstream обработка).

---

## Notes
- Offline делот служи за **тренинг, селекција и споредба на модели** преку F1-score.
- Online делот служи за **ниско-латентно предвидување** со Structured Streaming, каде Spark обработува micro-batches и ги испраќа резултатите во Kafka како `key/value`.

