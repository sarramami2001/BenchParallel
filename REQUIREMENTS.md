# Spécification Technique — BenchParallel

## 1. Objectif du projet

Concevoir et implémenter un **moteur d'analyse de logs d'infrastructure** en pipeline
parallèle, démontrant la maîtrise des concepts fondamentaux de programmation système :

- Parallélisme (multi-threads et multi-processus)
- Communication inter-processus (3 mécanismes IPC)
- Synchronisation (3 problèmes classiques intégrés structurellement)
- Benchmarking quantitatif (speedup, efficacité, throughput)

Le pipeline traite des fichiers volumineux (100+ MB) avec **recouvrement I/O-CPU
obligatoire** via un ring buffer :

```
┌──────────────┐      ┌──────────────────┐      ┌─────────────┐      ┌──────────────┐
│ I/O Streaming│ ───▶ │ Ring Buffer (8)   │ ───▶ │  Parsing +  │ ───▶ │  Agrégation  │
│ (Producer)   │      │ Producteur/Conso. │      │  CPU Analysis│      │  Map-Reduce  │
└──────────────┘      └──────────────────┘      └─────────────┘      └──────────────┘
     ↑ Chunk N+1 lu pendant que Chunk N est traité → OVERLAP
```

## 2. Critères du sujet couverts

| Critère exigé | Réalisation dans le projet | Fichier(s) |
|---|---|---|
| Multi-threads configurable | `thr_pipeline --workers N` | `src/threads/thr_pipeline.c` |
| Multi-processus configurable | `proc_*_pipeline --workers N` | `src/processes_*/` |
| Recouvrement I/O-CPU (overlap) | Ring buffer 8 slots + cond/sem | tous les modes parallèles |
| IPC : Pipe anonyme | Distribution round-robin, résultat par pipe | `proc_pipe_pipeline.c` |
| IPC : Mémoire partagée | `shm_open` + `mmap` + sémaphores POSIX | `proc_shm_pipeline.c` |
| IPC : File de messages | `mq_open` + work dispatch + poison pill | `proc_mq_pipeline.c` |
| Sémaphores POSIX | `sem_open`/`sem_wait`/`sem_post` dans SHM et MQ | `proc_shm_pipeline.c`, `proc_mq_pipeline.c` |
| Mutex + Variables condition | `pthread_mutex` + `pthread_cond` dans threads | `thr_pipeline.c` |
| Problème Producteur/Consommateur | Ring buffer borné (8 slots), sém. empty/full | **tous** les modes parallèles |
| Problème Barbier Endormi | Workers dorment (cond_wait/sem_wait), réveil par producteur | **tous** les modes parallèles |
| Problème Philosophes Dîneurs | Merge anti-deadlock par ordre asymétrique pair/impair | `thr_pipeline.c`, `proc_shm_pipeline.c` |
| Benchmarking comparatif | speedup, efficacité, throughput, export JSON+CSV | `pipeline.c`, dashboard |
| Dashboard de visualisation | Flask + Chart.js, 6 graphiques interactifs | `web/` |

## 3. Architecture du pipeline

### 3.1 Modèle de données

```c
log_event_t    → événement parsé (timestamp, host, service, severity, anomaly)
partial_result_t → résultat partiel d'un worker (MAP)
final_result_t   → résultat agrégé global (REDUCE)
```

### 3.2 Format d'entrée (logs d'infrastructure)

```
2026-05-30T14:23:01.456Z  web-01  nginx  ERROR  Connection refused to upstream server
```

Champs : `TIMESTAMP_ISO  HOST  SERVICE  SEVERITY  MESSAGE`

### 3.3 Étapes du traitement

1. **I/O Streaming** : Lecture par chunks (défaut 4 MB) avec ring buffer 8 slots.
   Chunk N+1 est lu pendant que les workers traitent Chunk N.

2. **Parsing** : Extraction structurée (host, service, sévérité, heure, message).
   Hashing FNV-1a pour agrégation par clé.

3. **Détection d'anomalies** : 9 types via pattern matching sur les messages :
   timeout, conn_refused, auth_failed, oom, disk_full, segfault,
   svc_unavail, net_failure, db_failure.

4. **Agrégation Top-N** : Top 32 erreurs, services impactés, hosts par worker.

5. **Reduce (Map-Reduce)** : Fusion des résultats partiels → résultat global.

### 3.4 Les 3 problèmes classiques intégrés

| Problème | Rôle structurel | Implémentation |
|----------|----------------|----------------|
| **Producteur/Consommateur** | Ring buffer borné : le reader (producteur) dépose des chunks, les workers (consommateurs) les analysent | Sémaphores empty/full + mutex (SHM), cond_wait/signal (threads) |
| **Barbier Endormi** | Workers inactifs dorment (pas de busy-wait), réveil à l'arrivée d'un chunk — le ring = salle d'attente | `cond_wait` (threads), `sem_wait(full)` (SHM), `mq_receive` bloquant (MQ) |
| **Philosophes Dîneurs** | Merge concurrent des résultats dans la structure partagée — prévention de deadlock par asymétrie | Mutex/sém. ordonnés : pair→(left,right), impair→(right,left) |

## 4. Les 5 modes d'exécution

### 4.1 Séquentiel (baseline)
- Fichier : `src/sequential/seq_pipeline.c`
- Aucun parallélisme, lecture + parse + reduce en série
- Sert de référence pour le calcul du speedup

### 4.2 Multi-threads (pthreads)
- Fichier : `src/threads/thr_pipeline.c`
- IPC : mémoire partagée native (même espace d'adressage)
- Sync : `pthread_mutex_t` + `pthread_cond_t`
- Patterns : Prod/Cons (ring + cond) + Barber (cond_wait) + Philosophes (merge asymétrique)
- Reader thread dépose dans le ring, N workers consomment

### 4.3 Multi-processus + Pipe
- Fichier : `src/processes_pipe/proc_pipe_pipeline.c`
- IPC : pipes anonymes (2 par worker : data + result)
- Le parent distribue en round-robin via `write()` sur les pipes
- Les enfants dorment sur `read()` bloquant (Barbier)
- Résultats renvoyés par pipe séparé → pas de contention (Philosophes dégénéré)

### 4.4 Multi-processus + Mémoire partagée
- Fichier : `src/processes_shm/proc_shm_pipeline.c`
- IPC : `shm_open` + `mmap` (ring buffer + résultat partagé dans le segment)
- Sync : sémaphores nommés POSIX (`sem_open`)
  - `sem_full` (signale chunk disponible)
  - `sem_empty` (signale slot libre)
  - `sem_mtx` (exclusion mutuelle sur head/tail)
  - `sem_fork_N` (fourchettes des philosophes)
- Patterns : les 3 complets (Prod/Cons + Barber + Philosophes)
- Race condition fixée : `count` field + `memcpy` vers local buffer avant release

### 4.5 Multi-processus + Message Queue
- Fichier : `src/processes_mq/proc_mq_pipeline.c`
- IPC : `mq_open` (dispatch de travail) + `shm_open` (stockage résultats)
- Fichiers mmap'd dans le parent, hérités par les enfants après fork
- Messages = offsets (file_idx, offset, length) — pas de copie de données
- Poison pill pour terminaison propre (fermeture du salon)
- Reduce séquentiel par le parent (un slot résultat par worker)

## 5. Format de sortie JSON (contrat dashboard)

Chaque binaire produit **une seule ligne JSON** sur stdout :

```json
{
  "variant": "thr_pipeline",
  "workers": 4,
  "num_files": 6,
  "total_bytes": 629145600,
  "total_lines": 8217489,
  "total_events": 8100000,
  "elapsed_ms": 1823.5,
  "throughput_mbps": 329.1,
  "time_read_ms": 850.2,
  "time_parse_ms": 1823.5,
  "time_aggregate_ms": 973.3,
  "severity": {"DEBUG": 1620000, "INFO": 4050000, "WARNING": 1215000, "ERROR": 972000, "CRITICAL": 243000},
  "anomalies": {"timeout": 42000, "conn_refused": 18000, ...},
  "hourly_events": [340000, 312000, ...],
  "hourly_errors": [42000, 38000, ...],
  "top_errors": [{"msg": "Connection timed out", "count": 42000}, ...],
  "top_services": [{"name": "nginx", "errors": 85000}, ...],
  "top_hosts": [{"name": "web-01", "errors": 32000}, ...]
}
```

## 6. Métriques de benchmarking

| Métrique | Formule | Source |
|----------|---------|--------|
| `elapsed_ms` | `t_end - t_start` | `clock_gettime(CLOCK_MONOTONIC)` |
| `throughput_mbps` | `total_bytes / elapsed_s / 2^20` | calculé |
| `speedup` | `T_seq / T_parallel` | dashboard (comparaison) |
| `efficiency` | `speedup / N_workers` | dashboard |
| `time_read_ms` | temps I/O (production des chunks) | mesuré par mode |
| `time_aggregate_ms` | temps post-read (parse + reduce) | `t_end - t_read_done` |

## 7. Dashboard Web

- **Backend** : Flask (Python 3.10+), invoque les binaires via `subprocess`
- **Frontend** : HTML5 + Chart.js + CSS custom (dark theme)
- **Fonctionnalités** :
  - Sélection multi-fichiers, choix du nombre de workers
  - Sélection des modes à comparer (checkboxes)
  - Tableau comparatif (12 colonnes)
  - 6 graphiques : sévérité (donut), anomalies (barres), temps/speedup/throughput (barres), distribution horaire (line)
  - Top 10 erreurs et services impactés

## 8. Génération de données

Script `scripts/gen_data.py` génère 6 types de logs réalistes :
- nginx.log, app.log, database.log, auth.log, system.log, network.log
- Corrélation temporelle (cascades de pannes)
- Distribution réaliste (plus d'erreurs entre 9h-18h)
- Volume configurable (`--size-mb`)

## 9. Environnement technique

| Composant | Version/Config |
|-----------|---------------|
| OS | Linux / WSL2 (Ubuntu 22.04+) |
| Compilateur | gcc avec `-O2 -Wall -Wextra -std=c11 -D_GNU_SOURCE` |
| Bibliothèques | libpthread, librt (mqueue + shm) |
| Python | ≥ 3.10 |
| Framework web | Flask 3.x |
| Visualisation | Chart.js 4.x |

## 10. Structure des fichiers

```
BenchParallel/
├── Makefile                    # Compilation des 5 binaires
├── REQUIREMENTS.md             # Ce document (spec technique)
├── README.md                   # Documentation utilisateur
├── src/
│   ├── common/
│   │   ├── bench.h/.c         # CLI parsing + timing haute résolution
│   │   ├── pipeline.h/.c     # Ring buffer, reduce, JSON output, CSV export
│   │   └── parser.h/.c       # Parser multi-format + détection anomalies
│   ├── sequential/            # Mode séquentiel (baseline)
│   ├── threads/               # Mode multi-threads (pthreads)
│   ├── processes_pipe/        # Mode multi-processus (pipes)
│   ├── processes_shm/         # Mode multi-processus (shm + sémaphores)
│   └── processes_mq/          # Mode multi-processus (message queue)
├── web/
│   ├── app.py                 # Flask routes
│   ├── runner.py              # Invocation binaires + calcul speedup
│   ├── templates/             # Jinja2 HTML
│   └── static/                # JS + CSS
├── scripts/
│   └── gen_data.py            # Générateur de logs réalistes
├── data/                      # Fichiers de logs générés
├── bin/                       # Binaires compilés
└── docs/                      # Présentation + script démo
```
- `avg/min/max_response_ms` — statistiques sur le champ response

## 6. Recouvrement I/O-CPU (contrainte critique)

| Mode | Mécanisme d'overlap |
|------|---------------------|
| `seq_pipeline` | Aucun (baseline de référence) |
| `thr_pipeline` | 1 reader thread + N workers via ring buffer + cond vars |
| `proc_pipe_pipeline` | Parent lit et distribue round-robin pendant que les enfants traitent |
| `proc_shm_pipeline` | Parent lit dans ring shm, enfants consomment via sémaphores |
| `proc_mq_pipeline` | Parent mmap le fichier, envoie offsets via MQ, enfants traitent |

## 7. Paramètres CLI

```
./bin/<variant> <file> [--workers N] [--chunk-size BYTES]
```

- `--workers N` : nombre de threads/processus (1-64)
- `--chunk-size BYTES` : taille des chunks I/O (défaut 4 MB)

## 8. Démos de synchronisation

### 8.1 Philosophes dîneurs
- 5 philosophes, 5 fourchettes = 5 sémaphores POSIX.
- Anti-deadlock : ordre asymétrique (pair: gauche→droite, impair: droite→gauche).

### 8.2 Barbier endormi
- Sémaphores `customers`, `barber`, mutex sur `waiting`.
- N sièges configurables.

### 8.3 Producteur / Consommateur
- Buffer borné, 3 sémaphores : `empty`, `full`, `mutex`.
- Nombre de producteurs et consommateurs configurables.

## 9. Dashboard Web

- **GET /** : formulaire de configuration (fichier, workers, modes)
- **POST /bench** : exécute le pipeline, retourne JSON avec résultats
- **GET /sync** : page des démos de synchronisation
- **POST /sync/run** : exécute une démo, retourne trace

Graphiques : temps d'exécution, speed-up, throughput (Chart.js).

## 10. Sécurité & robustesse

- Tous les `shm_open`/`mq_open`/`sem_open` vérifiés ; nettoyage via `atexit`.
- Ring buffer borné, pas de débordement.
- Paramètres validés : `workers ∈ [1,64]`, fichier whitelist `data/`.
- Pas d'exécution de commande arbitraire depuis le dashboard.

## 11. Limites connues

- POSIX uniquement (Linux / WSL2).
- `mqueue` peut nécessiter `sysctl fs.mqueue.msg_max` ajusté.
- Le ring buffer utilise 4 slots × chunk_size de mémoire.

## 12. Livrables

1. Code source : dépôt git complet.
2. Vidéo démo : `docs/demo.mp4` (script dans `docs/demo_script.md`).
3. Présentation : `docs/presentation.md`.
