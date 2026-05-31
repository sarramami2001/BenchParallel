# Script de la vidéo démo (~5-7 min)

## 0. Introduction (30 s)

**À dire** : "BenchParallel — un moteur d'analyse de logs d'infrastructure
en pipeline parallèle. On compare 5 modes d'exécution : séquentiel, threads,
processus+pipe, processus+mémoire partagée, processus+message queue.
On démontre 3 IPC et 3 problèmes classiques de synchronisation intégrés
structurellement dans le pipeline."

## 1. Build & Génération de données (45 s)

```bash
# Compilation des 5 binaires
make clean && make
ls -la bin/
# → seq_pipeline, thr_pipeline, proc_pipe_pipeline, proc_shm_pipeline, proc_mq_pipeline

# Génération de 6 fichiers de logs réalistes (100 MB chacun)
python3 scripts/gen_data.py --dir data/ --size-mb 100
ls -lh data/
# → nginx.log, app.log, database.log, auth.log, system.log, network.log (~600 MB total)
```

**À montrer** : les 5 binaires compilés, les 6 fichiers de logs générés.

## 2. Exécution CLI — Séquentiel baseline (30 s)

```bash
./bin/seq_pipeline data/nginx.log data/app.log
```

**À dire** : "Le mode séquentiel traite tous les fichiers un par un, un chunk
à la fois. Pas de parallélisme. C'est notre référence pour calculer le speedup."

**À montrer** : la sortie JSON (elapsed_ms, total_events, throughput).

## 3. Exécution CLI — Threads (45 s)

```bash
./bin/thr_pipeline data/nginx.log data/app.log --workers 4
```

**À dire** : "Mode multi-threads. Un thread reader (producteur) dépose les
chunks dans un ring buffer de 8 slots. 4 threads workers (barbiers) dorment
sur cond_wait et se réveillent quand un chunk arrive. Le ring buffer est le
Producteur/Consommateur borné. Après traitement, chaque worker merge ses
résultats via le pattern Philosophes Dîneurs avec ordre asymétrique pair/impair
pour éviter le deadlock."

**À montrer** : speedup ~3-4× vs séquentiel.

## 4. Exécution CLI — Processus + Pipe (30 s)

```bash
./bin/proc_pipe_pipeline data/nginx.log data/app.log --workers 4
```

**À dire** : "Fork de 4 processus. Le parent distribue les chunks en round-robin
via les pipes. Chaque enfant dort sur read() — c'est le Barbier Endormi.
Les résultats reviennent par un pipe séparé."

## 5. Exécution CLI — Processus + SHM (45 s)

```bash
./bin/proc_shm_pipeline data/nginx.log data/app.log --workers 4
```

**À dire** : "Le mode le plus complet. Le ring buffer est en mémoire partagée
(shm_open + mmap). 3 sémaphores nommés : sem_full pour réveiller les workers,
sem_empty pour bloquer le producteur, sem_mtx pour l'exclusion mutuelle.
Les workers copient les données localement avant de libérer le slot — ça fixe
une race condition quand le ring wrappe. Et le merge utilise N sémaphores
fork avec l'asymétrie pair/impair des Philosophes Dîneurs."

**À montrer** : performance proche des threads (même mécanisme de ring).

## 6. Exécution CLI — Processus + MQueue (30 s)

```bash
./bin/proc_mq_pipeline data/nginx.log data/app.log --workers 4
```

**À dire** : "Les fichiers sont mmap'd avant le fork — zéro copie. Les messages
ne contiennent que des offsets (file_idx + offset + length). Les workers dorment
sur mq_receive (Barbier), terminaison par poison pill."

## 7. Dashboard Web (90 s)

```bash
cd web && pip install -r requirements.txt && python3 app.py
# → Ouvrir http://localhost:5000
```

**Actions à montrer** :
1. Sélectionner tous les fichiers .log
2. Workers = 4
3. Cocher les 4 modes parallèles (le séquentiel est lancé automatiquement)
4. Cliquer "Lancer l'Analyse"

**À commenter** :
- Le tableau comparatif (temps, débit, speedup, efficacité)
- Le graphique des temps d'exécution (barres)
- Le graphique speedup (barres) — threads et SHM en tête
- Le donut sévérité (répartition DEBUG/INFO/WARNING/ERROR/CRITICAL)
- Les anomalies détectées (9 types)
- La distribution horaire (plus d'erreurs en journée)
- Le top 10 erreurs et services impactés

**Refaire avec workers = 1, 2, 4, 8** pour montrer la scalabilité.

## 8. Code Highlights (60 s)

**Montrer dans l'IDE** :

1. `src/common/pipeline.h` — les structures `ring_buffer_t`, `partial_result_t`, `final_result_t`
2. `src/threads/thr_pipeline.c` lignes 45-75 — le worker_thread avec cond_wait (Barbier)
3. `src/threads/thr_pipeline.c` lignes 75-80 — philosophers_merge (anti-deadlock)
4. `src/processes_shm/proc_shm_pipeline.c` lignes 100-130 — sem_wait/sem_post dans le worker
5. `src/common/parser.c` — les anomaly_patterns[] et detect_anomaly()

## 9. Conclusion (30 s)

**À dire** : "Tous les critères du sujet sont couverts :
- Multi-threads et multi-processus configurables
- 3 mécanismes IPC (pipe, shm, mqueue)
- 3 problèmes classiques intégrés structurellement (pas des démos isolées)
- Sémaphores POSIX, mutex, variables condition
- Benchmarking comparatif avec dashboard interactif
- Données réalistes avec détection d'anomalies

Le code est modulaire, les résultats reproductibles, et le dashboard
permet de visualiser les performances en un clic."
