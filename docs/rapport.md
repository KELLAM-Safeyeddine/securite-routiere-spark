<div align="center">
  <img src="assets/logo_emsi.png" alt="EMSI" width="240">
  <img src="assets/logo_honoris.jpg" alt="Honoris United Universities" width="210">

  <h1>Sécurité routière au Maroc<br>Analyse Spark et classification de la gravité des victimes</h1>

  <p><strong>Mini-projet — Contrôle Processus décisionnel Big Data</strong></p>

  <p>KELLAM Safeyeddine<br>TOURAS Adam<br>AAYD Amjad</p>

  <p><strong>Encadrement : Pr. Ghizlane Bouahouat</strong></p>

  <p>EMSI — École Marocaine des Sciences de l’Ingénieur<br>Membre de Honoris United Universities<br>5e année IA et Data<br>Année universitaire 2026–2027</p>
</div>

<div style="page-break-after: always;"></div>

---

## 1. Contexte et problématique

Nous cherchons à exploiter les données ouvertes de sécurité routière pour orienter la prévention au Maroc. Nous construisons une chaîne qui collecte quatre classeurs NARSA, simule leur arrivée progressive, les traite avec Structured Streaming et Spark SQL, puis applique un Pipeline MLlib. Nous exposons les résultats dans une application Flask dont le backend appelle Spark.

Notre problématique initiale, validée par l’enseignante, était de prédire la gravité d’un accident à partir de ses caractéristiques. L’inspection préalable révèle que les quatre classeurs contiennent uniquement des tableaux de totaux annuels. Nous ne disposons d’aucune ligne décrivant un accident ou ses caractéristiques.

Nous avons donc retenu une adaptation : **classifier la gravité des victimes selon le milieu, en utilisant les effectifs agrégés comme poids**. Nous distinguons cette décision méthodologique de la validation enseignante de la problématique initiale. Nous ne présentons jamais une victime comme un accident. Notre modèle fournit une distribution estimée de gravité pour deux milieux ; il ne prédit pas la gravité d’un accident individuel.

## 2. Présentation et inspection des sources

Nous utilisons les ressources XLSX des quatre fiches suivantes, dans la thématique Sécurité routière du portail data.gov.ma :

| Année | Fiche source | Fichier conservé |
|---|---|---|
| 2021 | [Statistiques des accidents 2021](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2021) | `data/accidents_2021.xlsx` |
| 2022 | [Statistiques des accidents 2022](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-de-l-annee-2022) | `data/accidents_2022.xlsx` |
| 2023 | [Statistiques des accidents 2023](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2023) | `data/accidents_2023.xlsx` |
| 2024 | [Statistiques des accidents 2024](https://data.gov.ma/data/dataset/statistiques-des-accidents-de-la-circulation-routiere-2024) | `data/accidents_2024.xlsx` |

Nous récupérons les URL de ressources par l’API CKAN `https://data.gov.ma/data/api/3/action/package_show?id=<identifiant>`. La commande de collecte affiche l’URL de téléchargement retournée et conserve les fichiers XLSX sans modifier leur contenu.

Nous avons rencontré une interruption de connexion du portail lors d’une nouvelle exécution. Nous retentons les connexions jusqu’à trois fois. Si l’actualisation reste impossible, le notebook l’indique et réutilise les quatre fichiers bruts livrés, en appliquant les mêmes contrôles. Nous ne remplaçons pas une donnée absente par une valeur inventée ; sans les quatre copies locales, l’exécution s’arrête.

Nous avons ouvert chacun des quatre classeurs avant de définir le schéma du pipeline :

| Année | Feuille | Colonnes exactes | Lignes de données |
|---|---|---|---:|
| 2021 | Feuil1 | Année 2021 ; Agglomération ; Hors agglomération ; Total | 5 |
| 2022 | Feuil1 | Année 2022 ; Agglomération ; Hors agglomération ; Total | 5 |
| 2023 | Feuil1 | Année 2023 ; Agglomération ; Hors agglomération ; Total | 5 |
| 2024 | Feuil1 | Année 2024 ; Agglomération ; Hors agglomération ; Total | 5 |

Les cinq libellés sont, pour chaque année : `Total Accidents`, `Tués`, `Blessés Graves`, `Blessés légers`, `Total Victimes`. La première colonne contient des indicateurs, malgré son en-tête annuel. Les trois autres contiennent leurs effectifs. Nous ne disposons donc pas d’une table d’accidents.

## 3. Démarche

### 3.1. Collecte et harmonisation

Nous utilisons Python pour la requête CKAN et la lecture XLSX avec openpyxl. Nous vérifions les feuilles, les en-têtes, les cinq libellés attendus et le caractère entier, non négatif et non manquant des valeurs. Nous contrôlons, pour chaque indicateur, que les deux milieux donnent le total national. Nous vérifions aussi que les trois classes de victimes donnent le total des victimes, dans chacun des deux milieux et au niveau national. Les quatre classeurs satisfont ces contrôles.

Nous extrayons l’année du contexte du classeur, contrôlé contre son premier en-tête, puis transformons les colonnes de milieu en lignes. La correspondance est la suivante :

| Élément source | Élément harmonisé |
|---|---|
| Année 2021 / 2022 / 2023 / 2024 | `annee`, entier de 2021 à 2024 |
| Agglomération | `milieu = agglomeration` |
| Hors agglomération | `milieu = hors_agglomeration` |
| Total Accidents | `indicateur = accidents` |
| Tués | `indicateur = tues` |
| Blessés Graves | `indicateur = blesses_graves` |
| Blessés légers | `indicateur = blesses_legers` |
| Total Victimes | `indicateur = victimes` |
| Valeur numérique de la cellule | `nombre`, entier long |
| Colonne Total | Contrôle de cohérence, exclue des observations |

Nous obtenons 40 observations : quatre années, deux milieux et cinq indicateurs. La clé est `(annee, milieu, indicateur)`. Nous ne fusionnons pas les totaux avec les composantes. Le schéma est identique entre années après extraction du millésime ; nous documentons cette différence réelle sans supposer d’autres changements absents des fichiers inspectés.

### 3.2. Traitement en temps réel simulé

Nous déposons un fichier JSON de dix lignes par année, avec un délai réglable. Le dépôt est atomique : nous écrivons d’abord un fichier provisoire hors du dossier surveillé puis le renommons dans celui-ci. Le stream ne lit donc pas un fichier partiellement écrit.

Nous utilisons `spark.readStream` avec un schéma explicite et `maxFilesPerTrigger=1`. Chaque micro-lot passe par `foreachBatch`. Nous normalisons les libellés et contrôlons les données par Spark SQL avant d’écrire le Parquet. Nous enregistrons le numéro de lot, son année et le nombre de lignes après l’écriture réussie.

Nous conservons le checkpoint pour reprendre les lots déjà lus. Une réexécution du même numéro de lot remplace sa sortie, ce qui évite d’ajouter une deuxième copie. Nous contrôlons aussi les clés dupliquées entre lots. Les entrées de simulation ne sont pas redéposées si elles existent déjà. Tous ces fichiers restent dans le dossier temporaire du système, hors Git.

Nous simulons l’arrivée de tableaux annuels ; nous ne prétendons pas disposer d’événements d’accidents en direct. Le notebook démarre la requête avant les dépôts et attend le traitement de chaque année : quatre micro-lots de dix observations sont ingérés.

### 3.3. Prétraitement et analyses Spark SQL

Nous réalisons le nettoyage sémantique avec des expressions SQL `CASE`, `trim`, `lower` et `CAST`. Nous interrompons le traitement si des années, milieux, indicateurs ou effectifs sont invalides. Nous contrôlons les doublons avec `GROUP BY` et `HAVING`.

Nous créons ensuite une vue `bilan` par année et milieu en pivotant les indicateurs avec `SUM(CASE WHEN ...)`. Nous calculons :

- les effectifs nationaux par année, en additionnant les deux milieux ;
- les tués pour 100 accidents : `100 × tués / accidents` ;
- la part des victimes graves : `100 × (tués + blessés graves) / victimes` ;
- l’évolution annuelle des accidents avec `LAG`.

Nous utilisons `NULLIF` dans les divisions. L’évolution de 2021 reste non disponible en l’absence de données 2020. Le ratio de tués pour 100 accidents est un rapport d’effectifs : il ne correspond pas à la proportion d’accidents mortels, car plusieurs victimes peuvent être liées au même accident.

### 3.4. Classification MLlib et séparation temporelle

Nous limitons la table ML aux trois indicateurs de victimes. Nous définissons les classes 0 = blessé léger, 1 = blessé grave et 2 = tué. Chaque cellule année–milieu–classe porte un poids égal à son effectif.

| Jeu | Années | Cellules agrégées | Victimes comptabilisées |
|---|---|---:|---:|
| Entraînement | 2021–2023 | 18 | 519 596 |
| Test | 2024 | 6 | 211 148 |

Nous utilisons le milieu comme seule variable explicative. L’année sert à séparer les jeux et n’entre pas dans les features. Les effectifs, la classe et les totaux annuels ne sont pas des features. Nous ne créons aucune ligne individuelle artificielle.

Nous construisons un Pipeline : `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `LogisticRegression`, en mode multinomial. Nous choisissons une régularisation L2 de 0,01, au maximum 100 itérations et une tolérance de 10⁻⁸. Les transformations apprises et le classifieur sont ajustés uniquement sur 2021–2023. Nous ne choisissons pas les paramètres à partir des métriques de 2024.

Nous évaluons avec `MulticlassClassificationEvaluator`, en utilisant `weightCol` pour l’accuracy et le F1 pondéré. Nous calculons la matrice avec les sommes des poids par classe réelle et classe prédite. Ces calculs respectent les effectifs observés ; ils ne rendent pas les victimes indépendantes et ne mesurent pas une performance individuelle. Nous comparons le modèle à une référence majoritaire déterminée sur l’entraînement.

### 3.5. Application

Nous développons un backend Flask et une page HTML. À chaque actualisation, le backend ouvre les sorties Parquet du streaming, exécute les agrégations Spark SQL, recharge le Pipeline MLlib enregistré, recalcule les métriques sur 2024 et produit les probabilités pour les deux milieux. Nous montrons également les informations des micro-lots effectivement traités. Nous n’utilisons pas de résultats numériques codés en dur dans l’interface.

## 4. Résultats et interprétation

### 4.1. Évolution nationale

| Année | Accidents | Tués | Blessés graves | Blessés légers | Victimes |
|---|---:|---:|---:|---:|---:|
| 2021 | 114 626 | 3 685 | 10 743 | 154 411 | 168 839 |
| 2022 | 113 625 | 3 499 | 10 929 | 153 179 | 167 607 |
| 2023 | 123 274 | 3 819 | 11 686 | 167 645 | 183 150 |
| 2024 | 143 272 | 4 024 | 14 718 | 192 406 | 211 148 |

Nous observons une baisse du nombre d’accidents en 2022, puis une hausse en 2023 et 2024. L’augmentation de 2023 à 2024 atteint **16,222 %**. Nous ne pouvons pas attribuer cette évolution à un facteur particulier sans données sur le trafic, le recensement et les circonstances.

### 4.2. Comparaison des milieux en 2024

| Milieu | Accidents | Tués | Victimes | Tués pour 100 accidents | Part grave parmi les victimes |
|---|---:|---:|---:|---:|---:|
| Agglomération | 114 957 | 1 890 | 162 132 | 1,644 | 8,288 % |
| Hors agglomération | 28 315 | 2 134 | 49 016 | 7,537 | 10,823 % |

Nous observons un volume d’accidents plus important en agglomération et une gravité relative plus élevée hors agglomération. Le ratio de tués pour 100 accidents y est environ 4,58 fois celui de l’agglomération. Ce constat justifie d’examiner séparément le volume et les conséquences corporelles, sans déduire un risque individuel ou une causalité.

### 4.3. Classification sur l’année non vue 2024

| Méthode | Accuracy pondérée | F1 pondéré |
|---|---:|---:|
| Régression logistique multinomiale MLlib | 0,911238 | 0,868918 |
| Classe majoritaire de 2021–2023 | 0,911238 | 0,868918 |

Nous prédisons « blessé léger » pour les deux milieux. La matrice pondérée complète est la suivante ; les lignes correspondent aux classes réelles et les colonnes aux classes prédites :

| Réelle / Prédite | Blessé léger | Blessé grave | Tué |
|---|---:|---:|---:|
| Blessé léger | 192 406 | 0 | 0 |
| Blessé grave | 14 718 | 0 | 0 |
| Tué | 4 024 | 0 | 0 |

Nous obtenons ainsi un rappel nul pour les blessés graves et les tués. L’accuracy de 91,12 % reflète la part des blessés légers dans le test. Le modèle n’améliore pas la décision de classe par rapport à la référence majoritaire. Nous ne revendiquons donc pas une détection efficace des victimes graves.

Les probabilités par milieu, calculées par le Pipeline et affichées dans le notebook et l’application, permettent de lire les distributions apprises au-delà de la classe dominante. Nous les interprétons comme des estimations agrégées fondées sur trois années, sans validation de leur calibration individuelle.

| Milieu | P(blessé léger) | P(blessé grave) | P(tué) | Classe prédite |
|---|---:|---:|---:|---|
| Agglomération | 92,576 % | 5,977 % | 1,447 % | Blessé léger |
| Hors agglomération | 88,003 % | 7,795 % | 4,201 % | Blessé léger |

Nous calculons ces probabilités avec le modèle entraîné sur 2021–2023. Le milieu hors agglomération reçoit une probabilité estimée plus élevée pour les classes graves, mais la classe légère reste dominante. Nous distinguons cette distribution estimée des proportions réellement observées en 2024.

## 5. Utilité pour la prise de décision

Nous retenons deux orientations descriptives : examiner les actions susceptibles de réduire les volumes en agglomération et approfondir les facteurs de gravité hors agglomération. Nous suivons simultanément les accidents, les tués et les blessés graves pour ne pas confondre fréquence et conséquences.

Nous utilisons la chaîne Spark pour rendre les contrôles, les indicateurs et la restitution reproductibles. Les nouvelles années pourraient être traitées selon la même démarche après inspection du schéma. Nous ne fondons pas une décision individuelle de prévention sur le classifieur actuel : sa décision majoritaire ignore les classes graves.

## 6. Limites et perspectives

Nous disposons de quatre tableaux annuels seulement, soit huit contextes année–milieu. Les 24 cellules de victimes ne constituent pas un échantillon de 730 744 observations indépendantes. Les victimes peuvent appartenir au même accident ; aucun identifiant ne permet d’étudier cette dépendance.

Nous ne connaissons ni l’exposition au trafic, ni les circonstances, ni les caractéristiques des usagers ou véhicules. Nous ne pouvons pas calculer un risque par kilomètre ou estimer la gravité d’un accident individuel. Les données de victimes ne permettent pas de compter les accidents mortels ou graves. Le test temporel repose sur une seule année et la classe légère domine les effectifs.

Nous avons constaté un changement du premier en-tête selon l’année, avec des libellés et colonnes de milieu identiques dans ces quatre ressources. Notre lecture vérifie explicitement cette structure ; une publication future différente demanderait une nouvelle correspondance. Nous refusons les schémas inattendus plutôt que de supprimer silencieusement des données.

Notre ingestion est une simulation de publications annuelles. Le faible volume ne nécessite pas techniquement un cluster ; nous utilisons Spark en mode local pour mettre en œuvre les étapes demandées et vérifier leur intégration.

Pour revenir à la problématique initiale, nous aurions besoin de données individuelles autorisées, avec une gravité définie par accident et des caractéristiques disponibles au moment de la prédiction. Nous pourrions alors construire un modèle plus informatif et l’évaluer sur une période future. Nous gardons cette perspective hors de l’implémentation actuelle.

## 7. Reproduction

Nous fournissons le code, les quatre XLSX, les versions des dépendances, le notebook commenté et les instructions de lancement dans le README. Nous utilisons Python 3.11, Java 17 et PySpark 3.5.7. Nous conservons les chemins des sources relatifs au projet et tous les fichiers de fonctionnement hors du dépôt.

Nous exécutons la collecte et l’inspection, démarrons le stream, simulons les arrivées, attendons les quatre micro-lots, puis exécutons l’analyse et l’entraînement avant de lancer l’application. Le notebook reprend ces étapes dans un dossier temporaire isolé et conserve ses sorties d’exécution pour la lecture.

Nous avons vérifié l’ingestion des quatre micro-lots de dix lignes, la concordance des totaux SQL avec chaque classeur, la séparation de 18 cellules d’entraînement et six de test, la somme de la matrice à 211 148 victimes et la normalisation des probabilités. Le modèle sauvegardé puis rechargé reproduit les mêmes résultats. Nous avons exécuté les six cellules de code du notebook sans erreur et obtenu une réponse HTTP 200 de l’application, avec les agrégations, les lots, les métriques, la matrice et les prédictions visibles dans le navigateur.
