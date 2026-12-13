# MediPulse — essai MQTT isolé

Ce dossier propose une variante autonome du simulateur et du bridge. Il ne remplace pas les scripts validés dans simulator/. Le générateur crée 20 nouvelles mesures synthétiques, cinq patients, une mesure par seconde et un horodatage au moment de l'envoi. Il ne lit ni ne modifie le JSONL de référence. Il ne reproduit pas les cinq scénarios d'alerte du simulateur initial.

## Raouia · Windows sans Docker

Depuis la racine du dépôt, exécuter `python -B docker-mqtt/test_offline.py`. Les cinq tests utilisent uniquement la bibliothèque standard. Ils vérifient le lot généré, le rejet de données invalides et la sélection de la destination. Ils ne prouvent aucune livraison réseau.

## Kaoutar · essai sur un poste Docker

Depuis le dossier docker-mqtt, sur un poste avec Docker Compose v2, lancer les commandes dans l'ordre. Conserver FORWARD à "no". Le projet de démonstration a un nom distinct pour éviter une collision avec la plateforme.

```powershell
docker compose -p medipulse-mqtt-lab config --quiet
docker compose -p medipulse-mqtt-lab up --build -d
docker compose -p medipulse-mqtt-lab ps -a
docker compose -p medipulse-mqtt-lab logs mqtt-publisher mqtt-bridge
```

Attendre environ 25 secondes après le démarrage du publisher avant de lire les logs. Il doit sortir avec le code 0. Le bridge reste en écoute. Vérifier 20 MQTT ACK côté publisher et 20 DRY RUN OK côté bridge, 5 patients, mêmes identifiants, aucune erreur et aucun DUPLICATE. Conserver les logs avant de fermer le projet de démonstration.

```powershell
docker compose -p medipulse-mqtt-lab logs --no-color mqtt-publisher mqtt-bridge | Out-File -Encoding utf8 mqtt-lab.log
docker compose -p medipulse-mqtt-lab down
```

## Intégration ultérieure dans le fichier unique du groupe

Le fichier compose.yaml est un banc d'essai. Pour la livraison, reporter les trois services et le réseau mqtt-private dans le docker-compose.yml commun. Remplacer les deux chemins de build par ./docker-mqtt et le chemin source du montage par ./docker-mqtt/mosquitto.conf. Placer le bridge sur le même réseau que le service Kafka tout en conservant son accès à mqtt-private. Garder le publisher sur le réseau privé uniquement. Le service Mosquitto autorise les connexions anonymes uniquement pour cette démo isolée, sans publication de port sur l'hôte.

Ne pas activer le transfert sans accord de l'équipe. Le bridge accepte seulement medipulse_docker_demo en mode Kafka, après création et autorisation de ce nouveau topic et vérification de l'adresse interne. Il refuse medical_sensors_mqtt_test, réservé aux 20 mesures à contrôler dans Bronze/Silver. Ne jamais relancer le publisher historique pour cet essai.

Cette démonstration ne valide ni Kafka, ni S3A, ni le déploiement unifié. La déduplication est en mémoire et limitée à la durée du processus. Une défaillance du bridge demande une vérification manuelle des logs.
