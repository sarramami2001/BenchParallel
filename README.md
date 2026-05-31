# BenchParallel — Moteur d'Analyse de Logs Parallèle avec Benchmarking

**Projet académique** : Traitements Intensifs, Parallèle & Benchmarking

## Livrables

| # | Livrable | Localisation |
|---|----------|-------------|
| 1 | Code source + spec technique | Ce dépôt Git + [REQUIREMENTS.md](REQUIREMENTS.md) |
| 2 | Vidéo démo | Script dans [docs/demo_script.md](docs/demo_script.md) |
| 3 | Présentation | [docs/presentation.md](docs/presentation.md) |

## Architecture

Un **pipeline streaming** avec recouvrement I/O-CPU et 3 problèmes classiques
de synchronisation intégrés structurellement :

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           PIPELINE STREAMING                                 │
│                                                                              │
│  [Fichiers] ──▶ [Ring Buffer 8 slots] ──▶ [N Workers] ──▶ [Reduce/Merge]   │
│   Producer       Producteur/Consommateur   Barbier Endormi  Philosophes      │
│   (I/O)          (borné, sém/mutex+cond)   (wait/signal)    (anti-deadlock) │
│                                                                              │
│            Overlap : Chunk N+1 lu pendant que Chunk N est traité             │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Données réalistes

Le générateur (`scripts/gen_data.py`) produit 6 types de logs d'infrastructure :
- nginx.log, app.log, database.log, auth.log, system.log, network.log
- Format : `TIMESTAMP_ISO HOST SERVICE SEVERITY MESSAGE`
- 9 types d'anomalies détectées (timeout, OOM, segfault, etc.)
- Corrélation temporelle (cascades de pannes réalistes)

## 5 Modes d'exécution

| Mode | Parallélisme | IPC | Sync | Patterns |
|------|-------------|-----|------|----------|
| `seq_pipeline` | aucun (baseline) | — | — | — |
| `thr_pipeline` | N threads | mutex+cond | Prod/Cons + Barber + Philosophes | Ring buffer + cond_wait + merge asymétrique |
| `proc_pipe_pipeline` | N processus | **Pipes** | Prod/Cons + Barber | Round-robin + read() bloquant |
| `proc_shm_pipeline` | N processus | **SHM + sém.** | Prod/Cons + Barber + Philosophes | Ring en shm + sem_wait + fork sém. |
| `proc_mq_pipeline` | N processus | **MQueue** | Prod/Cons + Barber | mmap + mq_receive + poison pill |

## Installation & Compilation

### Prérequis

- **Linux** ou **WSL2** (Ubuntu 22.04+) — POSIX requis (`mqueue`, `shm_open`, `sem_open`)
- `gcc`, `make`, `librt`, `libpthread`
- Python ≥ 3.10, Flask

```bash
# Installation des dépendances système
sudo apt install build-essential libc6-dev

# Compilation
make                    # → bin/seq_pipeline, bin/thr_pipeline, etc.

# Génération de données (100 MB par fichier × 6 = 600 MB)
python3 scripts/gen_data.py --dir data/ --size-mb 100

# Dashboard web
cd web && pip install -r requirements.txt && python3 app.py
# → http://localhost:5000
```

## Utilisation CLI

```bash
# Baseline séquentielle
./bin/seq_pipeline data/nginx.log data/app.log

# Multi-threads (4 workers)
./bin/thr_pipeline data/nginx.log data/app.log --workers 4

# Multi-processus avec différents IPC
./bin/proc_pipe_pipeline data/nginx.log data/app.log --workers 4
./bin/proc_shm_pipeline  data/nginx.log data/app.log --workers 4
./bin/proc_mq_pipeline   data/nginx.log data/app.log --workers 4

# Options
./bin/thr_pipeline data/ --workers 8 --chunk-size 4194304 --csv results.csv
```

Chaque binaire produit un objet JSON sur **stdout** :
```json
{"variant":"thr_pipeline","workers":4,"num_files":2,
 "total_bytes":209715200,"total_lines":2642978,"total_events":2600000,
 "elapsed_ms":625.4,"throughput_mbps":319.4,
 "severity":{"DEBUG":520000,"INFO":1300000,"WARNING":390000,"ERROR":312000,"CRITICAL":78000},
 "anomalies":{"timeout":21000,"conn_refused":9000,...},
 "top_errors":[{"msg":"Connection timed out","count":21000},...],
 "top_services":[{"name":"nginx","errors":42000},...]}
```

## Configuration Git

```bash
# Initialisation du dépôt
cd BenchParallel
git init
git add .
git commit -m "Initial commit: BenchParallel parallel log analysis engine"

# Lien avec un remote (GitHub/GitLab)
git remote add origin https://github.com/VOTRE_USER/BenchParallel.git
git branch -M main
git push -u origin main
```

## Structure du projet

```
BenchParallel/
├── Makefile                    # Compilation (5 targets)
├── REQUIREMENTS.md            # Spécification technique détaillée
├── README.md                  # Ce fichier
├── .gitignore                 # Exclut bin/, __pycache__, gros fichiers data/
├── src/
│   ├── common/
│   │   ├── bench.h/.c        # CLI parsing + timing (clock_gettime)
│   │   ├── pipeline.h/.c     # Ring buffer, reduce map-reduce, JSON/CSV output
│   │   └── parser.h/.c       # Parser de logs + détection 9 anomalies
│   ├── sequential/            # seq_pipeline.c — baseline
│   ├── threads/               # thr_pipeline.c — pthreads + ring + philosophes
│   ├── processes_pipe/        # proc_pipe_pipeline.c — fork + pipes
│   ├── processes_shm/         # proc_shm_pipeline.c — shm + sémaphores
│   └── processes_mq/          # proc_mq_pipeline.c — mqueue + mmap
├── web/
│   ├── app.py                 # Flask routes (/bench POST)
│   ├── runner.py              # Invocation binaires + calcul speedup
│   ├── templates/             # Jinja2 (index.html, base.html)
│   └── static/                # app.js (Chart.js), style.css
├── scripts/
│   └── gen_data.py            # Générateur de logs (6 types, corrélés)
├── data/                      # Fichiers de logs générés (.log)
├── bin/                       # Binaires compilés (gitignored)
└── docs/
    ├── presentation.md        # Slides de la présentation
    └── demo_script.md         # Script de la vidéo démo
```

## Métriques de benchmarking

| Métrique | Formule |
|----------|---------|
| `elapsed_ms` | `clock_gettime(CLOCK_MONOTONIC)` end - start |
| `throughput_mbps` | total_bytes / elapsed_s / 1048576 |
| `speedup` | T_séquentiel / T_parallèle |
| `efficiency` | speedup / N_workers |

## Documentation

- **[REQUIREMENTS.md](REQUIREMENTS.md)** — Spécification technique complète
- **[docs/presentation.md](docs/presentation.md)** — Slides de présentation (15 slides)
- **[docs/demo_script.md](docs/demo_script.md)** — Script pour enregistrer la vidéo démo
