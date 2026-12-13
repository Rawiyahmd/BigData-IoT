# MediPulse | Sources et ingestion MQTT vers Kafka

**ISSE-04 · Raouia Hamidi · Student 1 · 13 décembre 2026**

## Test MQTT-20 — lot figé

**Ne rien publier sur `medical_sensors_mqtt_test`.** Conserver les 20 messages pour le contrôle Bronze et Silver. Arrêter les bridges LIVE avant toute autre simulation. Ne pas relancer le producteur, recréer le topic ou réinitialiser les checkpoints.

| Étape | Résultat observé |
|---|---|
| 5 patients simulés | 20 mesures, 4 par patient |
| Mosquitto local, port 1883 | 20 acquittements MQTT, QoS 1 |
| Bridge vers Kafka distant via Tailscale | 20 acquittements Kafka, `acks=all` |
| Topic isolé, 3 partitions, réplication 1 | 20 messages relus et 20 identifiants uniques |
| Comparaison au JSONL | 0 perte, doublon, modification ou enregistrement invalide |

Ces résultats concernent un seul essai. La réplication à 1 ne protège pas contre la perte du seul broker.

## Référence et preuves

- Branche source `student1-iot-ingestion`, commit `039b7bd`. Le JSONL est versionné avec Git LFS. Vérifier que le fichier contient bien 20 objets JSON et non un pointeur LFS.
- [Lot original](generated_data/simulation_352e4df8404b4d1aaac6468928b9fcb7.jsonl)
- [Acquittements du bridge](reports/mqtt20/bridge.png) · [Résultat du consommateur](reports/mqtt20/validation.png) · [Transcription du terminal](reports/mqtt20/validation.txt)
- `650ee7f` introduit le publisher et le bridge. `6a1bfa6` corrige les dépendances. `039b7bd` ajoute le lot, la création du topic et le validateur.

## Fonctionnement

1. `simulator/live_simulator.py` génère des données synthétiques. `simulator/mqtt_publisher.py` lit le lot JSONL et publie une mesure par seconde sur `medipulse/constantes`. Les horodatages reflètent la génération préalable du lot.
2. `simulator/mqtt_kafka_bridge.py` reçoit les objets JSON UTF-8 et contrôle les champs requis. Sans `--send`, il reste en simulation. En mode LIVE, il emploie `patient_id` comme clé Kafka. Le test a utilisé explicitement le topic isolé, distinct du défaut `constantes` et du flux collectif `medical_sensors`.
3. `simulator/create_mqtt_topic.py` a vérifié les partitions 0, 1 et 2. `simulator/validate_mqtt_kafka.py` relit les trois partitions sans enregistrer d’offset de groupe. Il compare les objets à la référence par `record_id`. Attention, ce script choisit le dernier fichier `simulation_*.jsonl`. Pour les contrôles suivants, utiliser le fichier exact indiqué ci-dessus.

**Environnement testé** — Windows, Python 3.15.2, paho-mqtt 2.2.0, kafka-python 3.0.13, Mosquitto 2.1.4. Broker Kafka 4.1.1 annoncé par l'équipe, port externe 9092, protocole PLAINTEXT via Tailscale. Ne pas publier de secrets dans le dépôt.

| Type JSON | Champs |
|---|---|
| Chaîne | `record_id`, `patient_id`, `event_time` (UTC), `source` |
| Entier | `heart_rate`, `pulse_rate`, `respiratory_rate`, `spo2`, `time_seconds` |

## Validation suivante — en attente des permissions S3A

Après résolution par les étudiants 2 et 3, utiliser des chemins Bronze, Silver et checkpoints dédiés. Lire le lot existant depuis le début des trois partitions. Comparer les ensembles de `record_id` au JSONL, contrôler les doublons et les cinq patients. Vérifier les valeurs brutes en Bronze et documenter les transformations Silver. Conserver les compteurs avant et après, sans modifier la production ni les benchmarks 1K et 10K.

## Autres sources et tests

- [BIDMC](https://physionet.org/content/bidmc/1.0.0/) — `read_real_data.py` a conservé 468 lignes sur 481 et écarté 13 lignes incomplètes. Rejeu local testé. La transmission de ce lot historique reste à confirmer.
- [MIT-BIH](https://physionet.org/content/mitdb/1.0.0/) — 48 enregistrements, 47 sujets, 109 420 battements extraits, 7 variables numériques, 9 contrôles réussis. `prepare_ecg.py` produit `datasets/processed/mitbih_features.csv`. Séparer les ensembles par `subject_group` et respecter la casse de `beat_symbol`. La classification relève de Student 3.
- Les données historiques proviennent de sources publiques. L’équipe a simulé les dispositifs et n’a pas réalisé l’acquisition physique initiale.

### Génération locale avec le simulateur de Student 2

| Patients | Mesures | Durée (s) | Mesures/s |
|---:|---:|---:|---:|
| 50 | 10 000 | 0,218 | 45 779,66 |
| 100 | 100 000 | 2,389 | 41 862,28 |
| 500 | 500 000 | 15,247 | 32 793,23 |
| 1 000 | 1 000 000 | 21,99 | 45 474,35 |

Un essai par volume. Les débits concernent la génération locale uniquement. Le million de mesures a passé les contrôles locaux de qualité.

