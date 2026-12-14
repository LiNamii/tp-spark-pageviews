# TP Spark — pages vues de Wikipédia FR

Travail individuel : écrire un job PySpark utilisant l'API RDD pour analyser les pages vues du **1er novembre 2026**. Le job est dans `jobs/pages_fr.py` et les résultats calculés sont dans [results/20261101.md](results/20261101.md).

## Données

Les dumps horaires Wikimedia sont accessibles à l'adresse <https://dumps.wikimedia.org/other/pageviews/>. Chaque fichier contient une heure de données au format texte gzip ; une ligne a quatre champs séparés par des espaces, par exemple `fr.m Tour_Eiffel 231 0` : projet, titre de page, vues, octets de réponse.

Les noms de fichiers donnent l'heure de fin de l'intervalle, en UTC ([documentation Wikimedia](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageviews)). Pour couvrir exactement la journée UTC du 1er novembre, il faut les heures `01` à `23` du 1er novembre, puis le fichier `00` du 2 novembre. Le sujet indique `00` à `23`, ce qui décale la fenêtre d'une heure ; le job prend les bornes UTC exactes afin de comparer ses résultats à Topviews. Le script `telecharger.py` télécharge les 24 fichiers nécessaires dans `data/pageviews/` :

```powershell
python telecharger.py 20261101
```

Sans argument, le script télécharge le 1er novembre 2026.

## Démarrer Spark

Le fichier fourni s'appelle `docker-compose.yml` :

```powershell
docker compose up -d spark-master spark-worker-1 spark-worker-2
```

Les répertoires `data/` et `jobs/` sont montés dans les conteneurs sous `/work/data` et `/work/jobs`. Le job doit être soumis au cluster, jamais en mode `local[*]` :

```powershell
docker exec crunch-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

Arrêter les services Spark après le calcul :

```powershell
docker compose down
```

Interfaces disponibles avec le compose fourni : Spark master `http://localhost:8080`, Spark UI pendant l'application `http://localhost:4040`, historique `http://localhost:18080`.

## Questions à traiter

Ne conserver que les projets `fr` et `fr.m`. Exclure la page `-` et les titres contenant `:`.

1. Combien de pages distinctes ont été vues sur les 24 heures ?
2. Combien de vues au total sur ces pages ?
3. Quels sont les 10 articles les plus vus, en additionnant les heures et les projets desktop/mobile ?
4. Pour chaque nombre de mots du titre (mots séparés par `_`), combien de vues au total ?

La vérification indicative de la Q3 est disponible sur <https://pageviews.wmcloud.org/topviews/> en sélectionnant `fr.wikipedia.org` et le 1er novembre 2026. De petits écarts sont normaux, car Topviews retire quelques pages supplémentaires.
