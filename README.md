# TP 5 – Traitement de flux avec Kafka Streams

Guide de démarrage, de test et de réponses aux questions du TP.

## Structure du projet

```
kafka-streams-tp/
├── docker-compose.yml              # Kafka + Zookeeper + Kafka UI + création auto des topics
├── scripts/create-topics.sh        # Script manuel de création des topics (alternative)
├── exercice1-text-cleaner/         # Exercice 1 – Nettoyage de texte
├── exercices2-weather-streams/     # Exercice 2 – Analyse météo
└── exercice3-click-counter/
    ├── producer/                   # Interface web (port 8081)
    ├── streams/                    # Kafka Streams – comptage (port 8082)
    └── consumer/                   # API REST (port 8080)
```

## Prérequis

- Java 21
- Maven 3.9+
- Docker et Docker Compose

---

## 0. Démarrage de Kafka

```bash
# À la racine du projet
docker compose up -d
```

Vérifier que les conteneurs tournent :

```bash
docker ps
# Attendu : zookeeper, kafka, kafka-ui, kafka-init
```

Les topics sont créés automatiquement au démarrage par le service `kafka-init` :

`text-input`, `text-clean`, `text-dead-letter`, `weather-data`, `station-averages`, `clicks`, `click-counts`

Vérification :

```bash
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Alternative manuelle** (si besoin) :

```bash
./scripts/create-topics.sh
```

### Interfaces utiles

| Service | URL |
|---|---|
| Kafka broker | `localhost:9092` |
| Kafka UI | http://localhost:8090 |

---

## 1. Exercice 1 – Nettoyage de texte

### Lancer l'application

```bash
cd exercice1-text-cleaner
mvn spring-boot:run
```

Attendre : `Started Exercice1TextCleanerApplication`

### Ouvrir 3 terminaux

**Terminal A – Producer :**

```bash
docker exec -it kafka kafka-console-producer \
  --topic text-input \
  --bootstrap-server localhost:9092
```

**Terminal B – Messages valides :**

```bash
docker exec -it kafka kafka-console-consumer \
  --topic text-clean \
  --from-beginning \
  --bootstrap-server localhost:9092
```

**Terminal C – Messages rejetés :**

```bash
docker exec -it kafka kafka-console-consumer \
  --topic text-dead-letter \
  --from-beginning \
  --bootstrap-server localhost:9092
```

### Messages de test

Taper dans le Terminal A (Entrée après chaque ligne) :

```
Bonjour Kafka Streams
hello world
this is spam message
message contenant hack
   espaces   multiples   ici
```

Pour un message vide : appuyer sur **Entrée** directement.

### Résultats attendus

| Message envoyé | Topic cible | Valeur reçue |
|---|---|---|
| `Bonjour Kafka Streams` | `text-clean` | `BONJOUR KAFKA STREAMS` |
| `hello world` | `text-clean` | `HELLO WORLD` |
| `this is spam message` | `text-dead-letter` | `THIS IS SPAM MESSAGE` |
| `message contenant hack` | `text-dead-letter` | `MESSAGE CONTENANT HACK` |
| `   espaces   multiples   ici` | `text-clean` | `ESPACES MULTIPLES ICI` |
| *(vide)* | `text-dead-letter` | *(vide)* |

---

## 2. Exercice 2 – Analyse météo

### Lancer l'application

```bash
cd exercices2-weather-streams
mvn spring-boot:run
```

Attendre : `Started Exercices2WeatherStreamsApplication`

### Ouvrir 2 terminaux

**Terminal A – Producer météo :**

```bash
docker exec -it kafka kafka-console-producer \
  --topic weather-data \
  --bootstrap-server localhost:9092
```

**Terminal B – Consumer résultats :**

```bash
docker exec -it kafka kafka-console-consumer \
  --topic station-averages \
  --from-beginning \
  --bootstrap-server localhost:9092
```

### Messages de test

```
Station1,25.3,60
Station2,35.0,50
Station2,40.0,45
Station1,32.0,70
```

### Résultats attendus

```
Station2 : Temperature moyenne = 95.0 F, Humidite moyenne = 50.0 %
Station2 : Temperature moyenne = 99.5 F, Humidite moyenne = 47.5 %
Station1 : Temperature moyenne = 89.6 F, Humidite moyenne = 70.0 %
```

> `Station1,25.3,60` est ignoré (25,3 °C ≤ 30 °C).

### Message mal formé

```
Station1,error,60
```

→ Ignoré silencieusement (log WARN dans la console Spring Boot).

---

## 3. Exercice 3 – Comptage de clics

Lancer les **3 applications** dans **3 terminaux séparés** (dans cet ordre recommandé) :

**Terminal 1 – Kafka Streams :**

```bash
cd exercice3-click-counter/streams
mvn spring-boot:run
```

**Terminal 2 – Producer web (port 8081) :**

```bash
cd exercice3-click-counter/producer
mvn spring-boot:run
```

**Terminal 3 – Consumer REST (port 8080) :**

```bash
cd exercice3-click-counter/consumer
mvn spring-boot:run
```

### Tester l'interface web

Ouvrir : **http://localhost:8081**

Cliquer plusieurs fois sur **« Cliquez ici »**.

Alternative en ligne de commande :

```bash
curl -X POST "http://localhost:8081/click?userId=user1"
```

### Vérifier les topics Kafka

**Clics bruts :**

```bash
docker exec -it kafka kafka-console-consumer \
  --topic clicks \
  --from-beginning \
  --bootstrap-server localhost:9092 \
  --property print.key=true
```

Résultat attendu :

```
user1    click
user1    click
user1    click
```

**Comptages calculés :**

```bash
docker exec -it kafka kafka-console-consumer \
  --topic click-counts \
  --from-beginning \
  --bootstrap-server localhost:9092 \
  --property print.key=true
```

Résultat attendu :

```
user1    1
user1    2
user1    3
```

### API REST

```bash
curl http://localhost:8080/clicks/count
```

Résultat attendu après 5 clics :

```json
{
  "user1": 5,
  "totalClicks": 5
}
```

---

## 4. Résumé des ports

| Service | Port / URL |
|---|---|
| Kafka broker | `9092` |
| Kafka UI | http://localhost:8090 |
| Exercice 1 (Streams) | `8083` *(interne, pas d'API)* |
| Exercice 2 (Streams) | `8084` *(interne, pas d'API)* |
| Exercice 3 – Streams | `8082` *(interne, pas d'API)* |
| Exercice 3 – Producer web | http://localhost:8081 |
| Exercice 3 – Consumer REST | http://localhost:8080/clicks/count |

> **Important :** lancez le consumer REST (8080) **après** Kafka UI ou utilisez `docker compose up -d` tel que configuré (Kafka UI sur le port **8090**, pas 8080).

---

## 5. Arrêt propre

```bash
# Arrêter les applications Spring Boot : Ctrl+C dans chaque terminal

# Arrêter Docker
docker compose down

# Reset complet (supprime les volumes et l'état Kafka Streams)
docker compose down -v
```

### Dépannage

| Problème | Solution |
|---|---|
| `Port already in use` | Arrêtez les anciennes instances Spring Boot (IntelliJ ou terminaux) |
| `Unable to initialize state` (Ex. 3) | Une seule instance par `application-id` ; arrêtez l'ancienne avant de relancer |
| Topics manquants | Relancez `docker compose up -d` ou exécutez `./scripts/create-topics.sh` |
| Résultats incohérents après plusieurs tests | `docker compose down -v` puis relancez Kafka et les applications |

---

## 6. Réponses aux questions du TP

### Exercice 1

**Rôle du topic `text-dead-letter`**

Il stocke les messages invalides pour audit ou retraitement, sans bloquer le flux principal (`text-clean`).

**Pourquoi nettoyer les messages avant traitement ?**

Pour éviter des incohérences (espaces parasites, casse mixte) qui fausseraient comparaisons et traitements métier.

**Pourquoi convertir en majuscules avant de vérifier les mots interdits ?**

Pour une détection insensible à la casse : `hack`, `Hack` et `HACK` sont tous bloqués.

**Amélioration possible (liste dynamique de mots interdits)**

Charger la liste depuis un fichier (`Files.readAllLines`) ou une base de données (Spring Data + `@Scheduled` pour rechargement périodique).

---

### Exercice 2

**Pourquoi regrouper par station ?**

Kafka Streams n'agrège que des enregistrements partageant la même clé. Sans `groupByKey`, les moyennes seraient incorrectes.

**Différence `KStream` / `KTable`**

| | `KStream` | `KTable` |
|---|---|---|
| Nature | Flux d'événements | État courant par clé |
| Chaque message | Nouvel événement | Met à jour la valeur existante |
| Usage | Transformation, filtrage | Agrégation, jointures |

**Pourquoi le résultat d'une agrégation est une `KTable` ?**

L'agrégation représente l'état courant (ex. moyenne actuelle par station), pas l'historique complet des événements.

**Gestion d'un message mal formé**

Entourer le parsing d'un `try/catch`, retourner `false` dans le filtre et logger un WARN.

**Pourquoi Kafka Streams est adapté ici ?**

Pas d'infrastructure supplémentaire, état local géré (RocksDB), scalabilité horizontale, traitement en temps réel.

---

### Exercice 3

**Chaîne de traitement**

1. Le producer envoie `(userId, "click")` sur le topic `clicks`.
2. Kafka Streams agrège par clé et publie le compteur sur `click-counts`.
3. Le consumer REST lit `click-counts` et expose `GET /clicks/count`.

**Pourquoi utiliser une `KTable` pour le comptage ?**

Le compteur est un état cumulatif par utilisateur : chaque clic met à jour la valeur courante, ce que modélise une `KTable`.
