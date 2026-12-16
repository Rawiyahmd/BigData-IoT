# MediPulse — ECG Random Forest Evaluation Report

## 1. Objective

This experiment implements binary ECG beat classification using Apache Spark MLlib Random Forest.

The objective is to classify ECG beats into:
- Normal (label 0)
- Abnormal (label 1)

Two experiments were performed:
1. Baseline Random Forest.
2. Weighted Random Forest to address class imbalance.

## 2. Dataset and Preparation

**Source dataset:** `datasets/processed/mitbih_features.csv`

**Subject split manifest:** `datasets/processed/medipulse_subject_split.csv`

The ECG dataset is joined with the subject split manifest using `subject_group`.

The train/test separation is performed at subject level:
- Training subject groups: 38
- Testing subject groups: 9

### Label mapping

| Class | Label | ECG symbols |
|---|---:|---|
| Normal | 0 | N |
| Abnormal | 1 | L, R, V, A, F, j, a, E, J, e, S |

The symbols `/`, `f`, and `Q` are excluded from this binary classification experiment.

### Dataset distribution

| Dataset | Normal | Abnormal | Total |
|---|---:|---:|---:|
| Train | 60,694 | 21,290 | 81,984 |
| Test | 14,305 | 5,093 | 19,398 |
| Total | 74,999 | 26,383 | 101,382 |

## 3. ECG Features

Seven numerical features are used:

1. `rr_interval`
2. `mean_amplitude`
3. `std_amplitude`
4. `max_amplitude`
5. `min_amplitude`
6. `peak_to_peak`
7. `energy`

Spark MLlib `VectorAssembler` combines these columns into the `features` vector.

Invalid feature values are handled using `handleInvalid="error"`.

## 4. Model Configuration

Both experiments use Spark MLlib `RandomForestClassifier`.

| Parameter | Value |
|---|---|
| Algorithm | Random Forest |
| Number of trees | 100 |
| Maximum depth | 10 |
| Random seed | 42 |
| Label column | `label` |
| Features column | `features` |

### Baseline experiment

The baseline model is trained without class weights.

Output directory:

`data/mllib/ecg_random_forest/`

### Weighted experiment

The weighted model uses the `weightCol="class_weight"` parameter.

Class weights are calculated from the training dataset only:

| Class | Training count | Weight |
|---|---:|---:|
| Normal | 60,694 | 0.675388 |
| Abnormal | 21,290 | 1.925411 |

Output directory:

`data/mllib/ecg_random_forest_weighted/`

## 5. Evaluation Metrics

The models are evaluated on the same held-out test dataset.

Metrics include:
- Accuracy
- Weighted Precision
- Weighted Recall
- Weighted F1-score
- Abnormal-class Precision
- Abnormal-class Recall
- Abnormal-class F1-score

### Baseline results

| Metric | Result |
|---|---:|
| Accuracy | 70.33% |
| Weighted Precision | 65.59% |
| Weighted Recall | 70.33% |
| Weighted F1-score | 66.86% |
| Abnormal Precision | 37.60% |
| Abnormal Recall | 19.71% |
| Abnormal F1-score | 25.88% |

### Weighted Random Forest results

| Metric | Result |
|---|---:|
| Accuracy | 68.89% |
| Weighted Precision | 66.08% |
| Weighted Recall | 68.89% |
| Weighted F1-score | 67.15% |
| Abnormal Precision | 37.27% |
| Abnormal Recall | 27.06% |
| Abnormal F1-score | 31.35% |

## 6. Confusion Matrices

Rows represent actual labels; columns represent predicted labels.

### Baseline Random Forest

| Actual | Predicted Normal | Predicted Abnormal |
|---|---:|---:|
| Normal | 12,639 | 1,666 |
| Abnormal | 4,089 | 1,004 |

### Weighted Random Forest

| Actual | Predicted Normal | Predicted Abnormal |
|---|---:|---:|
| Normal | 11,986 | 2,319 |
| Abnormal | 3,715 | 1,378 |

## 7. Model Comparison

| Metric | Baseline | Weighted | Difference |
|---|---:|---:|---:|
| Accuracy | 70.33% | 68.89% | -1.44 pp |
| Weighted Precision | 65.59% | 66.08% | +0.49 pp |
| Weighted Recall | 70.33% | 68.89% | -1.44 pp |
| Weighted F1-score | 66.86% | 67.15% | +0.29 pp |
| Abnormal Precision | 37.60% | 37.27% | -0.33 pp |
| Abnormal Recall | 19.71% | 27.06% | +7.35 pp |
| Abnormal F1-score | 25.88% | 31.35% | +5.47 pp |

*pp = percentage points.*

## 8. Interpretation

The weighted model improves the detection of abnormal ECG beats.

Compared with the baseline:
- It correctly identifies 374 additional abnormal test examples.
- False negatives decrease from 4,089 to 3,715.
- Abnormal recall increases from 19.71% to 27.06%.
- Abnormal F1-score increases from 25.88% to 31.35%.

However:
- Accuracy decreases from 70.33% to 68.89%.
- False positives increase from 1,666 to 2,319.
- Abnormal precision decreases slightly.

The weighted model therefore provides better abnormal-class recall, but this comes with an increase in false-positive predictions.

## 9. Saved Outputs

Both experiments save their trained models and predictions separately.

### Baseline

`data/mllib/ecg_random_forest/model/`

`data/mllib/ecg_random_forest/predictions/`

### Weighted

`data/mllib/ecg_random_forest_weighted/model/`

`data/mllib/ecg_random_forest_weighted/predictions/`

The saved model directories contain Spark model data and metadata. Prediction directories contain Parquet output files.

Successful output persistence was verified using the generated files and `_SUCCESS` markers.

## 10. Limitations and Future Work

- The experiment performs binary classification, not detailed multi-class ECG classification.
- The held-out test set contains 9 subject groups; further evaluation on independent subjects is needed.
- The weighted model improves abnormal recall but still misses many abnormal examples.
- Additional experiments may investigate feature engineering, model parameters, and threshold selection.
- Any model tuning should use a separate subject-level validation split or group cross-validation. The held-out test set should remain reserved for final evaluation.

## 11. Conclusion

Two ECG classification experiments were implemented using Apache Spark MLlib Random Forest.

The baseline model achieved 70.33% accuracy and 19.71% abnormal recall.

The weighted model achieved 68.89% accuracy and 27.06% abnormal recall, with an improved abnormal-class F1-score.

The weighted experiment demonstrates that class weighting can improve minority-class detection, although it increases false positives.

**Important:** These results represent an academic machine-learning experiment. The models have not been clinically validated and must not be used as medical diagnostic systems.
