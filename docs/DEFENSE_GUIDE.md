# ClusterGuard AI — Guide de soutenance

Soutenance : jeudi 10 décembre 2026. Support : `presentation/Presentation_ClusterGuard_AI.pptx` (13 diapositives, notes orateur
incluses) et son export `presentation/Presentation_ClusterGuard_AI.pdf`. Déroulé technique de la démo : `docs/DEMO_GUIDE.md`.

Régénérer le support après une modification : `python scripts/build_presentation.py` puis
`powershell -ExecutionPolicy Bypass -File scripts\export_presentation.ps1` (PowerPoint requis, produit le PDF et `build/slides/*.png`).

## 1. Avant la soutenance

- Ordinateur sur secteur, mise en veille désactivée (la veille a invalidé calib-01 et calib-02).
- `docker compose up -d`, puis `scripts\demo.ps1 -Step preflight` : attendre `PREFLIGHT OK`.
- Onglets ouverts : PDF du support, dashboard LIVE `http://127.0.0.1:8501`, REPLAY `http://127.0.0.1:8501/?mode=replay`.
- Plan B sans Docker : `scripts\demo.ps1 -Step replay` (port 8502). Vérifié le 9 décembre : le replay démarre et affiche le bandeau
  « historical recording test-01 ».

## 2. Fil conducteur par diapositive

| # | Diapositive | Message à faire passer |
|---|-------------|------------------------|
| 1 | Titre | Projet individuel, entièrement local, sans cloud. |
| 2 | Problématique | Trois pannes progressives (stockage, calcul, ingestion) ; question : que rapporte le ML par rapport à des règles ? |
| 3 | Solution | Cinq étapes, chacune portée par un composant Big Data distinct. |
| 4 | Architecture | Deux chemins : fenêtré (Spark, ≈ 31 s) et rapide (événements bruts, quelques secondes). |
| 5 | Infrastructure | Vrai cluster HDFS/YARN/Spark/Kafka, 21 conteneurs, ≈ 6,1 Gio. |
| 6 | Streaming | Fenêtres 30 s / pas 10 s / watermark 15 s ; latence médiane 31,3 s ; idempotence et commit après écriture. |
| 7 | Données | train-01, calib-03, test-01 séparés dans le temps ; modèle figé avant le test ; fenêtres corrélées. |
| 8 | Isolation Forest | Un modèle par sous-système ; score relatif, pas une probabilité ; seuil FPR ≤ 1 % sur calib-03. |
| 9 | Protocole | 6 injections bornées et réversibles ; vérité terrain issue de l'injecteur uniquement. |
| 10 | Résultats | Complémentarité : règles meilleures sur DataNode, IF plus précoce sur CPU et Kafka ; hybride F1 93 % mais FPR 9,4 %. |
| 11 | Dashboard | LIVE / REPLAY, utilisateur MongoDB en lecture seule. |
| 12 | Démo | Plan A LIVE, plan B REPLAY toujours étiqueté historique. |
| 13 | Bilan | Limites assumées : un hôte, 6 épisodes, calibration courte. |

## 3. Chiffres à connaître (source : `results/`, test-01)

| Mesure | Règles R1–R7 | Isolation Forest | Hybride |
|--------|--------------|------------------|---------|
| Précision | 100 % | 87 % | 89 % |
| Rappel | 81 % | 79 % | 97 % |
| F1 | 90 % | 83 % | 93 % |
| FPR | 0 % | 9,4 % | 9,4 % |
| Épisodes détectés (post-onset) | 6 / 6 | 5 / 6 | 6 / 6 |

- 229 fenêtres évaluées = 127 normales + 102 anormales ; 36 fenêtres de transition exclues.
- Délais : DataNode 2–4 s (règles) contre ≈ 50 s (IF) ; CPU et Kafka 51–59 s (IF) contre 69–77 s (règles).
- Seuils IF : compute 0,517 · hdfs 0,722 · kafka 0,620. FPR de l'IF compute seul : 8,7 %.
- Entraînement : 264 fenêtres propres, 104 544 lignes, 396 séries, 200 arbres, graine 42.

## 4. Questions probables et éléments de réponse

**Pourquoi Isolation Forest ?** Aucune panne étiquetée n'est disponible pour l'entraînement. L'IF apprend uniquement sur du trafic
normal, reste léger à l'inférence et n'impose aucune hypothèse de distribution. Un modèle par sous-système garde des unités cohérentes
et attribue l'alerte au bon composant.

**Le score est-il une probabilité ?** Non. C'est `−score_samples` : plus il est haut, plus la fenêtre est inhabituelle. Seul le seuil,
calibré sur calib-03, lui donne un sens opérationnel.

**Pourquoi pas de découpage aléatoire train/test ?** Les fenêtres se chevauchent de 20 s et sont donc corrélées. Un découpage aléatoire
ferait fuiter de l'information. La séparation se fait par run, dans le temps, et le modèle est figé à 23:24, avant le début du test à 23:26.

**Un FPR de 9,4 % est-il acceptable ?** Pas en production. Il est mesuré et affiché, sans être caché. Il vient de l'IF (règles : 0 %),
surtout du modèle compute (8,7 %). Pistes : calibration plus longue, seuil adaptatif, exiger plus de fenêtres consécutives.

**Pourquoi l'IF est-il lent sur la perte d'un DataNode ?** La panne est franche et binaire : le chemin rapide la voit en quelques
secondes. L'IF a besoin de fenêtres complètes, et l'âge du heartbeat doit d'abord augmenter. Les états de disponibilité sont donc
laissés aux règles.

**Pourquoi l'IF est-il plus précoce sur le CPU et Kafka ?** R4 et R6 attendent un seuil métier franchi sur plusieurs fenêtres. L'IF
réagit dès que le profil s'écarte du normal appris, avant ce seuil.

**Pourquoi 31 s de latence ?** En mode append, Spark n'émet une fenêtre qu'une fois le watermark dépassé (fin de fenêtre + 15 s). Il
faut ensuite le micro-batch suivant, Kafka et l'écriture MongoDB. C'est le prix de l'agrégation fenêtrée. Le chemin rapide couvre les
pannes de disponibilité.

**Garanties de livraison ?** Les offsets Kafka ne sont validés qu'après l'écriture MongoDB (au moins une fois). L'upsert par
`feature_id` rend la ré-livraison sans effet : 3 000 features rejouées ont produit 0 doublon.

**Comment est construite la vérité terrain ?** Uniquement à partir des horodatages de l'injecteur, jamais à partir du détecteur. Une
fenêtre est anormale si elle chevauche [injection, restauration]. Les fenêtres de transition sont exclues.

**Résultats généralisables ?** Avec prudence : un seul hôte, une soirée, 6 épisodes, incidents synthétiques, une seule graine. Ce sont
les limites de la diapositive 13.

**Sécurité ?** Proxy de l'API Docker en GET seul (liste + stats). Ports liés à 127.0.0.1. Identifiants dans `.env`, hors Git. Le
dashboard utilise un utilisateur MongoDB en lecture seule et n'a aucun accès Docker.

**Passage à l'échelle ?** Ajouter des partitions Kafka, des workers Spark et des DataNodes. Le collecteur et les modèles par
sous-système restent valables. Le multi-hôtes fait partie des perspectives.

## 5. Si la démo LIVE échoue

Ne pas déboguer devant le jury. Basculer sur REPLAY (`?mode=replay` ou `scripts\demo.ps1 -Step replay`), choisir *Jump to injection*,
lancer *Play*, et dire clairement qu'il s'agit de l'enregistrement historique test-01. Après la démo : `scripts\demo.ps1 -Step cleanup`.
