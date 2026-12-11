<div align="center">
  <img src="assets/logo_emsi.png" alt="EMSI" width="240">
  <img src="assets/logo_honoris.jpg" alt="Honoris United Universities" width="210">

  <h1>Sécurité routière au Maroc<br>Évolution des accidents et reconnaissance des profils de milieu avec Spark MLlib</h1>

  <p><strong>Mini-projet — Contrôle Processus décisionnel Big Data</strong></p>

  <p>KELLAM Safeyeddine<br>TOURAS Adam<br>AAYD Amjad</p>

  <p><strong>Encadrement : Pr. Ghizlane Bouahouat</strong></p>

  <p>EMSI — École Marocaine des Sciences de l’Ingénieur<br>Membre de Honoris United Universities<br>5e année IA et Data<br>Année universitaire 2026–2027</p>
</div>

<div style="page-break-after: always;"></div>

---

## 1. Contexte et problématique

Nous étudions les statistiques NARSA pour distinguer le volume des accidents de leurs conséquences corporelles, en agglomération et hors agglomération. Nous construisons un pipeline de collecte, Structured Streaming, Spark SQL et Spark MLlib, puis exposons ses résultats dans une application Flask.

Notre objectif initial, validé par l’enseignante, concernait la gravité d’un accident individuel. Les quatre fichiers sont des totaux annuels sans caractéristiques individuelles. Nous retenons donc la problématique adaptée : **analyser l’évolution annuelle des accidents et reconnaître les profils de gravité associés aux deux milieux**. Nous ne présentons pas cette nouvelle orientation comme déjà validée par l’enseignante.

Nous utilisons deux méthodes MLlib : LinearRegression estime le nombre d’accidents à partir de l’année et du milieu ; RandomForestClassifier reconnaît le milieu à partir de trois ratios observés. Il s’agit d’une exploration sur huit observations agrégées. La forêt ne prédit ni une classe de gravité individuelle ni un niveau de risque faible/élevé.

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

## 3. Collecte, harmonisation et ingestion

Nous récupérons les quatre ressources avec CKAN et conservons les XLSX bruts. Notre lecture vérifie les en-têtes, les indicateurs, les valeurs entières non négatives, les sommes par milieu et le total des victimes. Si le portail reste inaccessible après trois tentatives, le notebook signale l’échec et utilise les copies livrées, soumises aux mêmes contrôles.

Nous déplions les deux colonnes de milieu. Le schéma devient `annee, milieu, indicateur, nombre`. Nous normalisons les libellés avec CASE, trim, lower et CAST en Spark SQL. La colonne nationale Total sert au contrôle ; nous l’excluons des observations pour éviter le double comptage. Nous obtenons **40 observations d’indicateurs**, puis **huit contextes année–milieu** après pivot SQL.

| Libellé source | Valeur harmonisée |
|---|---|
| Agglomération / Hors agglomération | agglomeration / hors_agglomeration |
| Total Accidents | accidents |
| Tués | tues |
| Blessés Graves | blesses_graves |
| Blessés légers | blesses_legers |
| Total Victimes | victimes |

Nous démarrons une requête Structured Streaming sur un dossier JSON surveillé. La simulation dépose progressivement un fichier annuel de dix lignes, d’abord écrit hors du dossier puis renommé atomiquement. `maxFilesPerTrigger=1` limite le micro-lot à un fichier. Le notebook démarre le stream avant les arrivées et attend le traitement de chaque année.

Dans foreachBatch, nous exécutons les contrôles SQL dans la session du lot. Nous écrivons une partition Parquet par numéro de micro-lot ; retraiter ce numéro remplace sa sortie et ne l’ajoute pas une seconde fois. Le checkpoint conserve la progression, la simulation ne redépose pas une année existante et nous contrôlons les doublons entre lots. Le flux simule la publication de bilans annuels, sans événements d’accidents en direct. Les checkpoints, sorties et modèles restent hors Git dans le dossier temporaire du système.

## 4. Prétraitement Spark SQL et construction des contextes ML

Nous pivotons les cinq indicateurs avec SUM(CASE WHEN ...) et GROUP BY année, milieu. Nous calculons les totaux nationaux par somme des deux milieux et les évolutions annuelles avec LAG. NULLIF protège les divisions ; l’évolution de 2021 reste absente faute de données 2020.

Pour la forêt, nous calculons les trois variables suivantes sans arrondi avant apprentissage :

| Variable | Définition | Unité |
|---|---|---|
| tues_pour_100_accidents | 100 × tués / accidents | Tués pour 100 accidents |
| graves_pour_100_accidents | 100 × blessés graves / accidents | Blessés graves pour 100 accidents |
| victimes_par_accident | victimes / accidents | Victimes par accident |

Le premier indicateur est parfois appelé « taux de mortalité » ; nous utilisons une formulation explicite car son dénominateur est le nombre d’accidents, et non la population. Plusieurs victimes peuvent appartenir à un accident : ce ratio ne donne pas une proportion d’accidents mortels. La part des victimes graves parmi les victimes, affichée en analyse descriptive, utilise un autre dénominateur et n’est pas une feature de la forêt.

Nous exigeons les huit contextes complets et un nombre d’accidents strictement positif pour calculer ces ratios. Chaque contexte a le même poids : nous ne répliquons pas les lignes et ne pondérons plus l’entraînement par les effectifs de victimes.

## 5. Modélisation avec Spark MLlib

### 5.1. Séparation temporelle et références

| Usage | Années | Observations |
|---|---|---:|
| Entraînement des deux modèles évalués | 2021–2023 | 6 |
| Test des deux modèles | 2024 | 2 |
| Réentraînement de la régression de projection | 2021–2024 | 8 |

Nous fixons les choix de modèle avant le test, sans recherche d’hyperparamètres sur 2024. Nous conservons les deux observations 2024 hors des modèles évalués. La référence de régression reconduit, dans chaque milieu, le nombre d’accidents de 2023. La référence de classification prédit toujours la classe majoritaire de l’entraînement ; les classes étant à égalité (trois contextes chacune), nous choisissons le code 0 par convention.

### 5.2. Régression linéaire des accidents annuels

Nous construisons un Pipeline SQLTransformer → VectorAssembler → LinearRegression. Le SQLTransformer prépare l’année centrée (année − 2021) et le milieu binaire (0 = agglomération, 1 = hors agglomération). La cible est le nombre annuel d’accidents. Nous utilisons une régression avec intercept, regParam=0 et solver=normal.

Le modèle s’écrit : accidents estimés = intercept + coefficient année × (année − 2021) + coefficient milieu × code du milieu. Ce choix parcimonieux impose une pente commune aux deux milieux ; sans interaction année–milieu, il ne représente pas leurs éventuelles dynamiques distinctes. Le centrage de l’année améliore l’interprétation de l’intercept sans changer la forme du modèle.

Nous mesurons MAE et RMSE en nombre d’accidents par contexte sur les deux lignes de 2024. Nous montrons aussi les erreurs par milieu afin de ne pas masquer un écart important par une moyenne. Une erreur signée négative correspond à une sous-estimation.

### 5.3. Forêt aléatoire de reconnaissance du milieu

Nous construisons un Pipeline VectorAssembler → RandomForestClassifier. Les features sont uniquement les trois ratios SQL. La cible vaut 0 pour l’agglomération et 1 pour le milieu hors agglomération. Nous excluons l’année, le milieu et son code des features de la forêt.

Nous fixons 50 arbres, profondeur maximale 2, maxBins=8, featureSubsetStrategy=sqrt et seed=42. Une faible profondeur borne la complexité mais ne compense pas les six observations d’entraînement. Nous évaluons accuracy, F1 pondéré par le support et matrice de confusion 2 × 2 avec Spark. Les valeurs de la matrice comptent des contextes année–milieu, et non des victimes.

Les ratios d’un contexte doivent déjà être connus pour le classifier. Nous reconnaissons rétrospectivement un profil de milieu ; nous ne prédisons pas la gravité avant un accident. Les probabilités produites par la forêt ne sont pas calibrées sur un échantillon indépendant.

### 5.4. Scénario 2025–2035

Après la phase d’évaluation, nous réentraînons une régression distincte sur les huit lignes 2021–2024. Nous projetons chaque milieu de 2025 à 2035 et additionnons ses deux estimations pour le total national. Nous conservons la régression de test sauvegardée séparément : le modèle réentraîné avec 2024 ne sert jamais à calculer les métriques de test 2024.

Nous appelons cette sortie un **scénario de prolongement linéaire**, sans intervalle de prévision validé. Onze ans au-delà de 2024 constituent un horizon éloigné de quatre années d’historique. Le modèle ignore les ruptures de tendance, l’exposition au trafic et les politiques futures. La régression n’est pas contrainte à des valeurs positives ; nous ne tronquons pas silencieusement une éventuelle estimation négative. Les arrondis sont réservés à l’affichage et les totaux sont calculés avant arrondi.

## 6. Résultats

### 6.1. Bilan descriptif

| Année | Accidents | Tués | Blessés graves | Blessés légers | Victimes |
|---|---:|---:|---:|---:|---:|
| 2021 | 114 626 | 3 685 | 10 743 | 154 411 | 168 839 |
| 2022 | 113 625 | 3 499 | 10 929 | 153 179 | 167 607 |
| 2023 | 123 274 | 3 819 | 11 686 | 167 645 | 183 150 |
| 2024 | 143 272 | 4 024 | 14 718 | 192 406 | 211 148 |

Nous observons +16,222 % d’accidents de 2023 à 2024. En 2024, nous comptons 114 957 accidents en agglomération contre 28 315 hors agglomération. Les tués pour 100 accidents valent respectivement 1,644 et 7,537. La part de victimes graves, tués inclus, est de 8,288 % en agglomération et 10,823 % hors agglomération. Nous séparons les volumes des conséquences sans attribuer ces différences à une cause identifiée.

### 6.2. Évaluation sur 2024

Nous obtenons les résultats suivants après rechargement des modèles sauvegardés :

| Régression | MAE (accidents par contexte) | RMSE (accidents par contexte) |
|---|---:|---:|
| LinearRegression, entraînement 2021–2023 | 8 724,500 | 12 297,128 |
| Reconduction des effectifs de 2023 | 9 999,000 | 12 173,707 |

| Milieu en 2024 | Accidents observés | Estimation | Erreur signée (estimation − observation) |
|---|---:|---:|---:|
| Agglomération | 114 957 | 97 566,3 | -17 390,7 |
| Hors agglomération | 28 315 | 28 256,7 | -58,3 |

Nous réduisons la MAE par rapport à la référence, mais la RMSE se dégrade légèrement. La sous-estimation en agglomération atteint environ 17 391 accidents ; la moyenne des erreurs absolues masque une forte différence entre milieux. Nous ne concluons pas à une supériorité globale de la régression sur cette seule année.

| Classification | Accuracy | F1 pondéré par le support |
|---|---:|---:|
| RandomForestClassifier | 1,000 | 1,000 |
| Référence constante : agglomération | 0,500 | 0,333 |

| Milieu réel / Milieu prédit | Agglomération | Hors agglomération |
|---|---:|---:|
| Agglomération | 1 | 0 |
| Hors agglomération | 0 | 1 |

Nous classons correctement les deux contextes 2024. La matrice totalise deux observations : nous ne présentons pas ce résultat comme une preuve de généralisation. Le F1 pondéré repose ici sur un support d’une observation par classe.

| Milieu réel | Tués / 100 accidents | Graves / 100 accidents | Victimes / accident | Milieu prédit | P(agglomération) | P(hors agglomération) |
|---|---:|---:|---:|---|---:|---:|
| Agglomération | 1,644 | 10,045 | 1,410 | Agglomération | 86,0 % | 14,0 % |
| Hors agglomération | 7,537 | 11,199 | 1,731 | Hors agglomération | 4,0 % | 96,0 % |

Nous observons une séparation des profils sur ce test. Les probabilités de la forêt (86 % pour l’agglomération dans son contexte et 96 % pour le milieu hors agglomération dans le sien) ne sont pas des probabilités de gravité et leur calibration n’est pas validée.

### 6.3. Scénario de projection

| Année projetée | Agglomération | Hors agglomération | Total national |
|---|---:|---:|---:|
| 2025 | 110 619,4 | 36 976,6 | 147 596,0 |
| 2030 | 134 516,1 | 60 873,4 | 195 389,5 |
| 2035 | 158 412,9 | 84 770,1 | 243 183,0 |

Nous présentons une sélection du scénario ; les onze années figurent dans le notebook, l’application et la fiche HTML. Les valeurs sont arrondies à une décimale. Le scénario aboutit à environ **243 183 accidents en 2035**, sous l’hypothèse linéaire retenue.

La régression de test s’écrit environ 91 080,333 + 2 162 × (année − 2021) − 69 309,667 × code du milieu. La régression finale s’écrit environ 91 501,975 + 4 779,35 × (année − 2021) − 73 642,75 × code du milieu. L’ajout de 2024 fait donc plus que doubler la pente par milieu : cette sensibilité à une seule année souligne la fragilité des projections. La droite est ajustée à toutes les années d’apprentissage, sans être forcée à passer par le point observé en 2024.

## 7. Application et restitution

Notre backend Flask recharge les modèles sauvegardés et appelle Spark pour lire les sorties du streaming, recalculer les bilans, évaluer les deux modèles sur 2024 et produire les onze années du scénario. La page présente les erreurs de régression, les références, la matrice, les ratios et les milieux prédits, puis les projections par milieu et au niveau national. Les chiffres de l’application proviennent de calculs Spark exécutés à chaque actualisation.

Nous exposons deux méthodes MLlib, avec trois sauvegardes distinctes : régression de test, forêt de test et régression réentraînée pour les projections. Nous reprenons la démarche complète et les sorties d’exécution dans le notebook. La fiche HTML constitue une synthèse statique des résultats vérifiés ; nous la distinguons de l’application qui exécute Spark.

## 8. Utilité décisionnelle, limites et perspectives

Nous utilisons les bilans pour orienter une investigation : réduire les volumes en agglomération et étudier les facteurs de gravité hors agglomération. La projection illustre ce que produirait une hypothèse de tendance stable ; elle ne justifie pas à elle seule une décision de ressources jusqu’en 2035. La forêt décrit des ressemblances de profils déjà observés, sans identifier un niveau de risque individuel.

Nous disposons de huit contextes seulement. Les deux milieux d’une même année partagent un contexte national ; nous ne supposons pas leur indépendance. Le test repose sur deux observations : une erreur change l’accuracy de 50 points. Même 100 % ne démontre pas une généralisation robuste. Les victimes comptabilisées ne constituent pas autant d’exemples ML indépendants.

Nous n’avons ni exposition au trafic, ni caractéristiques individuelles, ni identifiants d’accident. Nous ne pouvons pas mesurer un risque par kilomètre, compter les accidents mortels à partir du nombre de tués ou établir une causalité. Les classes de victimes ne sont pas les labels de la nouvelle forêt.

Les quatre schémas ne diffèrent ici que par l’en-tête annuel ; notre lecteur refuse une structure inattendue. De nouvelles années ou une autre granularité demanderaient une inspection et une adaptation explicites. Pour une prévision crédible à long terme, nous aurions besoin d’une série plus longue, de variables d’exposition et d’une validation sur plusieurs années futures. Pour revenir à la gravité individuelle, nous aurions besoin de données autorisées à l’échelle de l’accident.

## 9. Reproduction et vérifications

Nous utilisons Python 3.11, Java 17 et PySpark 3.5.7. Le README décrit l’installation et l’ordre de lancement : collecte et inspection, streaming et simulation dans deux terminaux, analyse, entraînement des modèles et application. Les chemins des données sont relatifs au projet. Les modèles, checkpoints et sorties restent hors du dépôt ; le notebook emploie un dossier temporaire isolé.

Nous vérifions les quatre micro-lots de dix lignes, la concordance des totaux SQL avec chaque XLSX, les six lignes d’entraînement et les deux lignes de test, le rechargement des modèles, les métriques et la somme nationale des projections. Nous conservons les résultats de l’exécution du notebook et contrôlons les fichiers suivis avant publication.

Nous avons exécuté les sept cellules de code du notebook sans erreur. Les métriques et prédictions concordent avec une exécution distincte du pipeline après rechargement des sauvegardes MLlib. L’application répond en HTTP 200 et nous avons vérifié ses tableaux dans le navigateur. Les onze projections de la fiche HTML concordent avec les calculs Spark. Le dépôt conserve uniquement ses quatorze fichiers nécessaires, sans checkpoint, modèle entraîné ou environnement Python.
