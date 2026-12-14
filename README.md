# Sécurité routière au Maroc avec Apache Spark

Nous construisons un pipeline de collecte, d’ingestion progressive et d’analyse SQL des statistiques NARSA 2021–2024. Nous utilisons deux méthodes Spark MLlib : une régression linéaire du nombre annuel d’accidents et une forêt aléatoire de reconnaissance du milieu à partir de ratios de gravité. Notre application Flask présente les résultats calculés par Spark.

## Données et problématique

Nous utilisons quatre jeux de données de la thématique **Sécurité routière**, publiés sur data.gov.ma :

| Année | Fiche du jeu de données | Fichier brut fourni |
|---|---|---|
| 2021 | [Statistiques des accidents 2021](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2021) | `data/accidents_2021.xlsx` |
| 2022 | [Statistiques des accidents 2022](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-de-l-annee-2022) | `data/accidents_2022.xlsx` |
| 2023 | [Statistiques des accidents 2023](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2023) | `data/accidents_2023.xlsx` |
| 2024 | [Statistiques des accidents 2024](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2024) | `data/accidents_2024.xlsx` |

Nous avions retenu la prédiction de la gravité d’un accident à partir de ses caractéristiques. Les quatre fichiers contiennent uniquement des totaux annuels par milieu. Nous adaptons la problématique : **analyser l’évolution annuelle des accidents et reconnaître les profils de gravité associés à l’agglomération et au milieu hors agglomération**. Cette orientation se distingue de la problématique initialement validée par l’enseignante ; nous ne la présentons pas comme déjà validée.

Nous cherchons à comparer les volumes et les conséquences corporelles pour orienter la prévention. Chaque observation ML représente une année et un milieu : huit observations au total, sans pondération par les victimes. La forêt reconnaît le milieu d’un bilan déjà observé ; elle ne définit pas une classe de risque faible/élevé et ne prédit pas la gravité individuelle.

## Architecture

```text
data.gov.ma / API CKAN → 4 XLSX bruts
    → dépliage en lots JSON annuels → dossier surveillé
    → Spark Structured Streaming → nettoyage Spark SQL → Parquet
    → agrégations Spark SQL
    → pivot Spark SQL → 8 contextes année–milieu et 3 ratios de gravité
    → Pipeline MLlib LinearRegression : année + milieu → nombre d’accidents
    → Pipeline MLlib RandomForestClassifier : ratios → milieu
       entraînement 2021–2023 (6 lignes) / test 2024 (2 lignes)
    → réentraînement distinct de la régression sur 2021–2024 → scénario 2025–2035
    → backend Flask appelant Spark → page HTML
```

Nous stockons les fichiers de fonctionnement dans `processus_bigdata/` sous le dossier temporaire du système, obtenu avec `tempfile.gettempdir()`. Les checkpoints, lots simulés, Parquet et modèles restent hors du dépôt. Le notebook emploie un autre dossier temporaire isolé, supprimé à la fin. Les trois sauvegardes dans `models_v2/` sont la régression de test, la forêt et la régression finale : elles correspondent à deux méthodes, avec deux ajustements de la régression. Un ancien dossier `model/` de classification des victimes n’est plus utilisé ; nous exécutons `train` pour reconstruire les nouveaux modèles.

## Prérequis et installation

Nous utilisons **Python 3.11**, **Java 17** et **Apache Spark 3.5.7**, installé par le paquet PySpark. Les versions des dépendances directes figurent dans `requirements.txt`. Nous exécutons les commandes depuis la racine du projet, avec le même interpréteur Python dans les deux terminaux. Les commandes ci-dessous ciblent PowerShell sous Windows.

Nous plaçons l’environnement Python dans un dossier local persistant, hors du dépôt :

```powershell
py -3.11 -m venv (Join-Path $env:LOCALAPPDATA 'EMSI/processus-bigdata-env')
$pythonProjet = Join-Path $env:LOCALAPPDATA 'EMSI/processus-bigdata-env/Scripts/python.exe'
& $pythonProjet --version
java -version
& $pythonProjet -m pip install -r requirements.txt
```

Nous vérifions que Java 17 est accessible et que `JAVA_HOME`, s’il est défini, désigne ce JDK. Nous n’avons pas besoin d’une installation Spark séparée.

Sous Windows, nous utilisons `winutils.exe` et `hadoop.dll` de la version 3.3.5 du dépôt [cdarlint/winutils](https://github.com/cdarlint/winutils/tree/master/hadoop-3.3.5/bin), compatibles avec les appels natifs requis ici. Nous les installons hors du projet. Une ancienne DLL peut permettre l’écriture Parquet tout en empêchant le rechargement du modèle MLlib ; nous avons vérifié les deux opérations avec cette version.

Nous exécutons cette installation une fois dans PowerShell :

```powershell
$env:HADOOP_HOME = Join-Path $env:LOCALAPPDATA 'EMSI/processus-bigdata-hadoop'
$hadoopBin = Join-Path $env:HADOOP_HOME 'bin'
New-Item -ItemType Directory -Path $hadoopBin -Force | Out-Null
Invoke-WebRequest 'https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe' -OutFile (Join-Path $hadoopBin 'winutils.exe')
Invoke-WebRequest 'https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/hadoop.dll' -OutFile (Join-Path $hadoopBin 'hadoop.dll')
```

Nous configurons ensuite chaque terminal PowerShell avant de lancer les commandes du projet :

```powershell
$env:HADOOP_HOME = Join-Path $env:LOCALAPPDATA 'EMSI/processus-bigdata-hadoop'
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
$env:PYTHONDONTWRITEBYTECODE = '1'
$pythonProjet = Join-Path $env:LOCALAPPDATA 'EMSI/processus-bigdata-env/Scripts/python.exe'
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

Nous entraînons les deux modèles évalués sur six contextes des années 2021–2023 et testons sur les deux contextes de 2024, sans séparation aléatoire. La commande recharge les modèles sauvegardés et affiche MAE/RMSE pour la régression, accuracy/F1 pondéré et matrice 2 × 2 pour la forêt, références de comparaison et prédictions 2024. Une régression distincte réentraînée sur les huit lignes produit le scénario 2025–2035 ; elle ne sert pas aux métriques du test 2024.

La régression utilise l’année centrée sur 2021 et le milieu binaire ; elle impose une pente commune aux deux milieux. La forêt utilise uniquement `100 × tués / accidents`, `100 × blessés graves / accidents` et `victimes / accidents`, calculés sans arrondi en Spark SQL. Le milieu est sa cible. Nous fixons 50 arbres, une profondeur maximale de 2 et une graine de 42 avant le test. La référence de régression reconduit 2023 par milieu. La référence de classification choisit l’agglomération, les deux classes étant à égalité dans l’entraînement.

### 5. Application

```powershell
& $pythonProjet -B -m app.server
```

Nous ouvrons [l’application locale](http://127.0.0.1:5000). Le bouton d’actualisation déclenche les calculs Spark : agrégations, évaluation des deux modèles sur 2024 et scénario 2025–2035 à partir des sauvegardes. Nous consultons aussi les micro-lots effectivement traités. Nous redémarrons un serveur déjà lancé après mise à jour du code.

Nous ouvrons d’abord la page de l’application pour démarrer la session Spark. Le terminal affiche alors `Interface Spark : http://127.0.0.1:4040` ; nous utilisons l’URL réellement affichée pour consulter les jobs, les stages et les requêtes SQL. Si une autre session occupe ce port, Spark utilise un port suivant, par exemple 4041. Cette interface reste accessible pendant que la session Spark fonctionne. Une modification de sa configuration nécessite le redémarrage de l’application.

### 6. Notebook

Nous pouvons ouvrir `notebook/pipeline_securite_routiere.ipynb` dans notre lecteur de notebooks et exécuter les cellules dans l’ordre. Sans interface Jupyter, nous pouvons aussi exécuter et enregistrer toutes ses sorties avec les dépendances fournies :

```powershell
& $pythonProjet -B -c "import nbformat; from nbclient import NotebookClient; p='notebook/pipeline_securite_routiere.ipynb'; n=nbformat.read(p, as_version=4); NotebookClient(n, timeout=600).execute(); nbformat.write(n, p)"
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
docs/rapport.tex                        source LaTeX du rapport détaillé
docs/rapport.pdf                        rapport compilé pour la remise
docs/presentation.tex                   présentation Beamer au style bleu
docs/presentation.pdf                   support de soutenance compilé
docs/fiche_projet.html                  explication détaillée et résultats statiques
docs/assets/logo_emsi.png
docs/assets/logo_honoris.jpg
```

Nous réservons les deux logos à la page de garde du rapport.

Nous pouvons recompiler le rapport et la présentation Beamer depuis le dossier `docs/` avec Tectonic :

```powershell
Set-Location docs
tectonic rapport.tex
tectonic presentation.tex
Set-Location ..
```

Les deux logos sont chargés depuis `docs/assets/`. Le fichier Markdown conserve la restitution initiale ; le PDF et sa source LaTeX présentent la version détaillée destinée à la remise.

## Résultats et interprétation

Nous obtenons 40 observations agrégées et huit bilans année–milieu. En 2024, nous comptons **143 272 accidents**, **4 024 tués** et **211 148 victimes**. Les accidents augmentent de **16,222 %** par rapport à 2023.

Nous observons **1,644 tué pour 100 accidents en agglomération**, contre **7,537 hors agglomération** en 2024. Nous distinguons la prévention du volume élevé en agglomération et l’étude de la gravité plus forte hors agglomération. Ces ratios ne représentent pas une probabilité d’accident mortel.

Nous obtenons sur 2024 une **MAE de 8 724,5** et une **RMSE de 12 297,128 accidents par contexte** pour la régression. La reconduction de 2023 donne une MAE de 9 999,0 et une RMSE de 12 173,707 : la MAE s’améliore mais la RMSE se dégrade légèrement, avec une sous-estimation d’environ 17 391 accidents en agglomération.

La forêt obtient une **accuracy de 1,000 et un F1 pondéré de 1,000**, contre 0,500 et 0,333 pour la référence constante. Les deux contextes 2024 sont correctement reconnus ; un test de deux observations ne suffit pas à démontrer une généralisation robuste. La matrice compte des contextes, sans pondération par les victimes.

Le scénario de la régression réentraînée sur 2021–2024 aboutit à environ **243 183 accidents en 2035**. Nous l’interprétons uniquement comme un prolongement de tendance. L’ajout de 2024 fait passer la pente par milieu de 2 162 à 4 779,35 accidents par an, ce qui montre sa sensibilité à un historique très court.

## Limites

Nous harmonisons le premier en-tête qui varie entre `Année 2021` et `Année 2024`. Les deux colonnes de milieu et les cinq libellés d’indicateurs sont identiques dans les versions inspectées. Nous contrôlons leur structure à chaque lecture et interrompons le traitement si elle change, plutôt que d’ignorer une nouvelle colonne. Nous excluons la colonne nationale `Total` des calculs pour éviter le double comptage.

Nous disposons de huit contextes année–milieu, dont seulement deux au test : une erreur change l’accuracy de 50 points. Les contextes d’une même année partagent une situation nationale ; nous ne supposons pas leur indépendance. Nous n’avons ni exposition au trafic, ni météo, ni véhicule, ni âge, ni identifiant d’accident.

La forêt reconnaît un milieu à partir de ratios déjà observés, sans prévoir de futurs accidents ou une classe de gravité. Ses probabilités ne sont pas calibrées. Les tués pour 100 accidents ne représentent pas une proportion d’accidents mortels. La régression suppose une évolution linéaire avec pente commune aux milieux et ignore les ruptures de tendance. Nous présentons 2025–2035 comme un scénario indicatif, sans intervalle de prévision validé. Nous conservons les valeurs réelles du modèle, y compris une éventuelle estimation négative à signaler ; les arrondis ne servent qu’à l’affichage. Nous ne revendiquons ni causalité, ni prévision fiable à long terme, ni classification individuelle.

## Équipe et encadrement

Nous réalisons ce projet à l’EMSI (École Marocaine des Sciences de l’Ingénieur), membre de Honoris United Universities, en 5e année IA et Data, pour l’année universitaire 2026–2027.

- KELLAM Safeyeddine
- TOURAS Adam
- AAYD Amjad

Encadrement : **Pr. Ghizlane Bouahouat**. Cours : **Processus décisionnel Big Data — Contrôle**.
