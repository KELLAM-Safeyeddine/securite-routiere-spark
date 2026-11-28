# Sécurité routière au Maroc avec Apache Spark

Nous construisons un pipeline de collecte, d’ingestion progressive, d’analyse SQL et de classification à partir des statistiques NARSA de 2021 à 2024. Notre application Flask présente les résultats calculés par Spark.

## Données et problématique

Nous utilisons quatre jeux de données de la thématique **Sécurité routière**, publiés sur data.gov.ma :

| Année | Fiche du jeu de données | Fichier brut fourni |
|---|---|---|
| 2021 | [Statistiques des accidents 2021](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2021) | `data/accidents_2021.xlsx` |
| 2022 | [Statistiques des accidents 2022](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-de-l-annee-2022) | `data/accidents_2022.xlsx` |
| 2023 | [Statistiques des accidents 2023](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2023) | `data/accidents_2023.xlsx` |
| 2024 | [Statistiques des accidents 2024](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2024) | `data/accidents_2024.xlsx` |

Nous avions retenu la prédiction de la gravité d’un accident à partir de ses caractéristiques. L’inspection des quatre fichiers montre qu’ils contiennent uniquement des totaux annuels par milieu, sans accident individuel ni caractéristiques associées. Nous adaptons donc la classification à la **gravité des victimes selon le milieu**, avec les effectifs comme poids. Cette adaptation se distingue de la problématique initialement validée par l’enseignante.

Nous cherchons à comparer les volumes et la gravité observée entre agglomération et hors agglomération, pour orienter les actions de prévention. Le modèle estime une distribution de gravité selon le milieu ; nous ne le présentons pas comme un prédicteur de gravité par accident.

## Architecture

```text
data.gov.ma / API CKAN → 4 XLSX bruts
    → dépliage en lots JSON annuels → dossier surveillé
    → Spark Structured Streaming → nettoyage Spark SQL → Parquet
    → agrégations Spark SQL
    → Pipeline MLlib : encodage du milieu → régression logistique multinomiale
       entraînement 2021–2023 / test 2024, pondération par les effectifs
    → backend Flask appelant Spark → page HTML
```

Nous stockons tous les fichiers de fonctionnement dans `processus_bigdata/` sous le dossier temporaire du système, obtenu avec `tempfile.gettempdir()`. Les checkpoints, les lots simulés, les Parquet et le modèle restent hors du dépôt. Le notebook emploie un autre dossier temporaire isolé, supprimé à la fin de son exécution.

## Prérequis et installation

Nous utilisons **Python 3.11**, **Java 17** et **Apache Spark 3.5.7**, installé par le paquet PySpark. Les versions des dépendances directes figurent dans `requirements.txt`. Nous exécutons les commandes depuis la racine du projet, avec le même interpréteur Python dans les deux terminaux. Les commandes ci-dessous ciblent PowerShell sous Windows.

Nous plaçons l’environnement Python dans le dossier temporaire du système, hors du dépôt :

```powershell
py -3.11 -m venv (Join-Path $env:TEMP 'processus-bigdata-env')
$pythonProjet = Join-Path $env:TEMP 'processus-bigdata-env/Scripts/python.exe'
& $pythonProjet --version
java -version
& $pythonProjet -m pip install -r requirements.txt
```

Nous vérifions que Java 17 est accessible et que `JAVA_HOME`, s’il est défini, désigne ce JDK. Nous n’avons pas besoin d’une installation Spark séparée.

Sous Windows, nous utilisons `winutils.exe` et `hadoop.dll` de la version 3.3.5 du dépôt [cdarlint/winutils](https://github.com/cdarlint/winutils/tree/master/hadoop-3.3.5/bin), compatibles avec les appels natifs requis ici. Nous les installons hors du projet. Une ancienne DLL peut permettre l’écriture Parquet tout en empêchant le rechargement du modèle MLlib ; nous avons vérifié les deux opérations avec cette version.

Nous exécutons cette installation une fois dans PowerShell :

```powershell
$env:HADOOP_HOME = Join-Path $env:TEMP 'processus-bigdata-hadoop'
$hadoopBin = Join-Path $env:HADOOP_HOME 'bin'
New-Item -ItemType Directory -Path $hadoopBin -Force | Out-Null
Invoke-WebRequest 'https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe' -OutFile (Join-Path $hadoopBin 'winutils.exe')
Invoke-WebRequest 'https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/hadoop.dll' -OutFile (Join-Path $hadoopBin 'hadoop.dll')
```

Nous configurons ensuite chaque terminal PowerShell avant de lancer les commandes du projet :

```powershell
$env:HADOOP_HOME = Join-Path $env:TEMP 'processus-bigdata-hadoop'
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
$env:PYTHONDONTWRITEBYTECODE = '1'
$pythonProjet = Join-Path $env:TEMP 'processus-bigdata-env/Scripts/python.exe'
```

Sous Linux ou macOS, nous utilisons Python 3.11 et `pip install -r requirements.txt`, sans les utilitaires Windows. Nous remplaçons `& $pythonProjet` dans les commandes suivantes par notre interpréteur `python3.11`. Nous conservons l’option `-B` pour éviter les dossiers `__pycache__` dans le projet.

## Exécution du pipeline et de l’application

### 1. Collecte et inspection

Nous fournissons déjà les quatre fichiers bruts. Nous pouvons les récupérer à nouveau avec l’API CKAN, puis vérifier les colonnes et les sommes :

```powershell
& $pythonProjet -B -m src.pipeline collect
& $pythonProjet -B -m src.pipeline inspect
```

Nous interrogeons `https://data.gov.ma/data/api/3/action/package_show?id=<identifiant>`, puis téléchargeons la ressource XLSX retournée. La commande de collecte affiche son URL effective.

### 2. Démarrage du streaming — terminal 1

```powershell
& $pythonProjet -B -m src.pipeline stream
```

Nous laissons cette commande active pendant la simulation.

### 3. Simulation du flux — terminal 2

```powershell
& $pythonProjet -B -m src.pipeline simulate --interval 3
```

Nous déposons progressivement les quatre fichiers JSON annuels. Chaque fichier contient dix lignes. Nous attendons dans le terminal 1 les quatre messages de micro-lots, soit 40 lignes au total, puis arrêtons le streaming avec `Ctrl+C`.

Le dossier de fonctionnement conserve la progression : relancer la simulation ne redépose pas une année existante et le checkpoint reprend les lots déjà traités. Pour rejouer toute la démonstration depuis zéro, nous arrêtons d’abord le streaming et l’application, puis retirons uniquement le dossier temporaire `processus_bigdata/`. Nous conservons les XLSX du projet.

### 4. Agrégations et entraînement temporel

```powershell
& $pythonProjet -B -m src.pipeline analyse
& $pythonProjet -B -m src.pipeline train
```

Nous entraînons sur les 18 cellules de victimes des années 2021–2023. Nous évaluons sur les six cellules de 2024, sans séparation aléatoire. La commande affiche l’accuracy, le F1 pondéré, une matrice de confusion pondérée complète, la référence majoritaire et les probabilités par milieu.

### 5. Application

```powershell
& $pythonProjet -B -m app.server
```

Nous ouvrons [l’application locale](http://127.0.0.1:5000). Le bouton d’actualisation déclenche la lecture des sorties du streaming et les calculs Spark : agrégations, évaluation sur 2024 et prédictions à partir du modèle enregistré. Nous consultons également les micro-lots effectivement traités.

### 6. Notebook

Nous pouvons ouvrir `notebook/pipeline_securite_routiere.ipynb` dans notre lecteur de notebooks et exécuter les cellules dans l’ordre. Sans interface Jupyter, nous pouvons aussi exécuter et enregistrer toutes ses sorties avec les dépendances fournies :

```powershell
& $pythonProjet -B -c "import nbformat; from nbclient import NotebookClient; p='notebook/pipeline_securite_routiere.ipynb'; n=nbformat.read(p, as_version=4); NotebookClient(n, timeout=300).execute(); nbformat.write(n, p)"
```

Le notebook reprend la collecte, l’inspection de chaque classeur, l’harmonisation, l’arrivée progressive pendant une requête active, les requêtes SQL, l’entraînement MLlib, l’évaluation et l’interprétation. Nous retentons jusqu’à trois fois une connexion interrompue. Si le portail reste inaccessible, le notebook signale l’échec d’actualisation et utilise les quatre XLSX bruts fournis, après les mêmes contrôles de structure et de totaux. La commande `collect` conserve un échec explicite lorsqu’un téléchargement ne peut pas aboutir.

## Structure du dépôt

```text
README.md
requirements.txt
data/accidents_2021.xlsx ... accidents_2024.xlsx
src/pipeline.py                         collecte, streaming, SQL, MLlib
app/server.py                          backend Flask appelant Spark
app/templates/index.html               interface de consultation
notebook/pipeline_securite_routiere.ipynb
docs/rapport.md
docs/assets/logo_emsi.png
docs/assets/logo_honoris.jpg
```

Nous réservons les deux logos à la page de garde du rapport.

## Résultats et interprétation

Nous obtenons 40 observations agrégées et huit bilans année–milieu. En 2024, nous comptons **143 272 accidents**, **4 024 tués** et **211 148 victimes**. Les accidents augmentent de **16,222 %** par rapport à 2023.

Nous observons **1,644 tué pour 100 accidents en agglomération**, contre **7,537 hors agglomération** en 2024. Nous distinguons la prévention du volume élevé en agglomération et l’étude de la gravité plus forte hors agglomération. Ces ratios ne représentent pas une probabilité d’accident mortel.

Sur 2024, nous obtenons une accuracy de **0,911238** et un F1 pondéré de **0,868918**. Le modèle prédit la classe « blessé léger » pour les deux milieux et égale la référence majoritaire. Nous ne détectons donc aucun blessé grave ni tué avec la décision de classe : l’accuracy élevée reflète principalement le déséquilibre des effectifs. Nous présentons la matrice et les probabilités dans le notebook, le rapport et l’application.

## Limites

Nous harmonisons le premier en-tête qui varie entre `Année 2021` et `Année 2024`. Les deux colonnes de milieu et les cinq libellés d’indicateurs sont identiques dans les versions inspectées. Nous contrôlons leur structure à chaque lecture et interrompons le traitement si elle change, plutôt que d’ignorer une nouvelle colonne. Nous excluons la colonne nationale `Total` des calculs pour éviter le double comptage.

Nous disposons de huit contextes année–milieu, de trois années d’entraînement et d’une seule année de test. Les effectifs pondérés ne sont pas autant d’observations individuelles indépendantes. Nous n’avons ni exposition au trafic, ni météo, ni véhicule, ni âge, ni identifiant d’accident. Nous ne pouvons pas établir de causalité ou mesurer la performance d’une classification individuelle. La classe « tué » décrit une victime et ne compte pas les accidents mortels. Nous gardons la problématique initiale comme perspective nécessitant des données individuelles adaptées.

## Équipe et encadrement

Nous réalisons ce projet à l’EMSI (École Marocaine des Sciences de l’Ingénieur), membre de Honoris United Universities, en 5e année IA et Data, pour l’année universitaire 2026–2027.

- KELLAM Safeyeddine
- TOURAS Adam
- AAYD Amjad

Encadrement : **Pr. Ghizlane Bouahouat**. Cours : **Processus décisionnel Big Data — Contrôle**.
