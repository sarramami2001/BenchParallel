# BenchParallel — Présentation Détaillée

> **Sujet** : Traitements Intensifs, Parallèle & Benchmarking
> **Domaine** : Analyse parallèle de logs d'infrastructure

---

## Slide 1 — Problématique

**Contexte** : Les systèmes d'infrastructure génèrent des Go de logs par jour.
L'analyse séquentielle est trop lente pour du monitoring en temps quasi-réel.

**Question** : Comment exploiter le parallélisme (threads/processus) et les
mécanismes IPC pour accélérer l'analyse, tout en évitant les problèmes
classiques de synchronisation (deadlock, race condition, famine) ?

**Notre solution** : Un pipeline streaming parallèle avec 5 modes d'exécution,
3 mécanismes IPC, et 3 problèmes classiques de synchronisation intégrés
structurellement dans l'architecture.

---

## Slide 2 — Architecture Globale

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          PIPELINE STREAMING                               │
│                                                                           │
│  ┌─────────┐    ┌──────────────┐    ┌───────────┐    ┌──────────────┐   │
│  │ FICHIERS│───▶│ RING BUFFER  │───▶│  WORKERS  │───▶│   REDUCE     │   │
│  │ (I/O)   │    │ (8 slots)    │    │ (N config)│    │  (Map-Reduce)│   │
│  └─────────┘    └──────────────┘    └───────────┘    └──────────────┘   │
│   Producteur     Prod/Cons borné     Barbier endormi   Philosophes        │
│                  ├─ sém. empty      ├─ cond_wait       ├─ asymétrique    │
│                  ├─ sém. full       ├─ sem_wait         ├─ pair→(L,R)    │
│                  └─ mutex           └─ read() bloquant  └─ impair→(R,L) │
└─────────────────────────────────────────────────────────────────────────┘
```

**Principe clé** : Le producteur lit le chunk N+1 pendant que les workers
traitent le chunk N → **recouvrement I/O-CPU** (overlap).

---

## Slide 3 — Le Ring Buffer (Producteur/Consommateur)

**Problème classique** : le producteur ne doit pas écrire dans un buffer plein,
le consommateur ne doit pas lire un buffer vide.

**Notre implémentation** :
- Buffer circulaire de **8 slots** (taille configurable : 4 MB par défaut)
- 2 compteurs : `head` (écriture) et `tail` (lecture)
- Champ `count` pour éviter les race conditions (ajouté après bug fix)

**Synchronisation selon le mode** :

| Mode | Mécanisme | Attente producteur | Attente consommateur |
|------|-----------|-------------------|---------------------|
| Threads | mutex + cond | `cond_wait(&cond_full)` | `cond_wait(&cond_empty)` |
| SHM | sémaphores nommés | `sem_wait(sem_empty)` | `sem_wait(sem_full)` |
| Pipe | capacité pipe kernel | `write()` bloque si pipe full | `read()` bloque si pipe vide |
| MQ | capacité MQ (10 msg) | `mq_send()` bloque si full | `mq_receive()` bloque |

**Race condition corrigée** : Les workers copient les données dans un buffer local
(`memcpy`) avant de libérer le slot, pour éviter que le producteur n'écrase le
contenu pendant le traitement (problème quand le ring wrappe).

---

## Slide 4 — Le Barbier Endormi (Worker Dispatch)

**Problème classique** : les barbiers (workers) dorment quand il n'y a pas de
clients (chunks). Quand un client arrive, un seul barbier est réveillé.
La salle d'attente (ring) a une capacité limitée.

**Notre intégration structurelle** :
- **Les workers sont les barbiers** : ils dorment (bloqués) en l'absence de travail
- **Le ring buffer est la salle d'attente** : capacité = 8 chaises
- **Le producteur est le client** : son arrivée (dépôt d'un chunk) réveille 1 worker

**Mécanisme par mode** :
- Threads : `pthread_cond_signal(&cond_empty)` → réveille UN worker
- SHM : `sem_post(sem_full)` → libère UN processus en `sem_wait`
- MQ : `mq_send()` → débloque UN processus en `mq_receive()`
- Pipe : `write()` → débloque le `read()` du child assigné

**Avantage** : Pas de busy-wait → pas de CPU gaspillé quand pas de données.

---

## Slide 5 — Les Philosophes Dîneurs (Merge Anti-Deadlock)

**Problème classique** : N philosophes partagent N fourchettes. Si chacun prend
sa fourchette gauche simultanément → **deadlock** (attente circulaire).

**Notre intégration structurelle** :
- **Les workers sont les philosophes** : ils doivent merger leurs résultats dans
  la structure partagée `final_result_t`
- **Les fourchettes sont les mutex/sémaphores** : protègent les sections de la struct

**Solution anti-deadlock (asymétrie pair/impair)** :
```c
if (id % 2 == 0) {         // Philosophe PAIR
    lock(fork[left]);       //   → prend gauche d'abord
    lock(fork[right]);      //   → puis droite
} else {                    // Philosophe IMPAIR
    lock(fork[right]);      //   → prend droite d'abord
    lock(fork[left]);       //   → puis gauche
}
result_reduce(shared, &my_partial);  // merge protégé
unlock(fork[left]);
unlock(fork[right]);
```

**Pourquoi ça marche** : L'asymétrie casse le cycle d'attente circulaire.
Deux philosophes adjacents ne demandent jamais les mêmes fourchettes dans le
même ordre → impossible d'avoir une attente circulaire.

---

## Slide 6 — Mode Threads (pthread)

**Fichier** : `src/threads/thr_pipeline.c`

**Architecture** :
```
Main thread (Producer)       Worker threads (Consumers/Barbers)
─────────────────────       ──────────────────────────────────
open(file)                   while(1) {
read(chunk) ───┐               mutex_lock()
               │               while(count==0 && !done)
               ▼                 cond_wait(cond_empty)  ← BARBIER DORT
  mutex_lock()                 slot = dequeue()
  ring[head] = chunk           memcpy(local, slot)     ← FIX RACE
  head = (head+1)%8           count--
  count++                      cond_signal(cond_full)  ← RÉVEILLE PROD
  cond_signal(cond_empty)     mutex_unlock()
  mutex_unlock()               
                               process_chunk(local)    ← CPU INTENSIF
                             }
                             philosophers_merge()      ← PHILOSOPHES
```

**IPC** : Mémoire partagée native (même espace d'adressage)
**Sync** : `pthread_mutex_t` + `pthread_cond_t`
**Avantage** : Pas d'overhead de copie, context switch léger

---

## Slide 7 — Mode Processus + Pipe

**Fichier** : `src/processes_pipe/proc_pipe_pipeline.c`

**Architecture** :
```
Parent (Producer)                  N Children (Consumers)
─────────────────                  ─────────────────────
fork() × N                         read(data_pipe, &len)  ← BARBIER DORT
for each file:                     read(data_pipe, buf)
  read(file, chunk)                process_chunk(buf)
  write(data_pipe[rr], chunk)      ...repeat...
  rr = (rr+1) % N                 write(result_pipe, &partial)

write(zero) × N  ← POISON PILL    
for i in N:
  read(result_pipe[i], &partial)   ← REDUCE
  result_reduce(&final, &partial)
```

**IPC** : 2N pipes anonymes (N data + N result)
**Distribution** : Round-robin (charge équilibrée)
**Barbier** : `read()` bloquant = barbier endormi, `write()` = client arrive
**Philosophes** : Dégénéré — le parent fait le reduce séquentiellement, pas de contention

---

## Slide 8 — Mode Processus + Mémoire Partagée

**Fichier** : `src/processes_shm/proc_shm_pipeline.c`

**Architecture** :
```
                    SHARED MEMORY SEGMENT (shm_open + mmap)
┌────────────────────────────────────────────────────────────┐
│  shm_layout_t {head, tail, done, count, slot_used[8]}      │
│  final_result_t shared_result                               │
│  ring_data[8 × slot_size]                                   │
└────────────────────────────────────────────────────────────┘
         ▲                                    ▲
         │ sem_empty / sem_mtx                │ sem_full
         │                                    │
    Parent (Producer)                    N Children (Workers)
    sem_wait(empty)                      sem_wait(full)      ← BARBIER
    sem_wait(mtx)                        sem_wait(mtx)
    head, count++                        tail, count--
    sem_post(mtx)                        memcpy(local)       ← FIX RACE
    sem_post(full) ← RÉVEILLE            sem_post(mtx)
                                         sem_post(empty) ← RÉVEILLE PROD
                                         process_chunk(local)
                                         
                                         sem_wait(fork[L/R]) ← PHILOSOPHES
                                         result_reduce()
                                         sem_post(fork[L/R])
```

**IPC** : `shm_open("/logpipe_shm")` + `mmap(MAP_SHARED)`
**Sync** : 3 sémaphores nommés (full, empty, mutex) + N fork-sémaphores
**Les 3 patterns complets** sont présents dans ce mode

---

## Slide 9 — Mode Processus + Message Queue

**Fichier** : `src/processes_mq/proc_mq_pipeline.c`

**Architecture** :
```
Parent:                              N Children:
  mmap(files)  ← ZÉRO COPIE           while(1) {
  for chunks:                            mq_receive(work)    ← BARBIER DORT
    msg = {file_idx, offset, len}        if(msg.stop) break  ← POISON PILL
    mq_send(mq_work, msg)               process_chunk(file_maps[idx]+off, len)
  for workers:                           → results[i]        ← SHM résultat
    mq_send(poison_pill)               }
  waitpid() × N
  reduce(results[0..N-1])
```

**IPC combiné** :
- `mq_open` pour le dispatch de travail (messages légers = offsets seulement)
- `shm_open` pour stocker les résultats (1 slot `partial_result_t` par worker)

**Optimisation** : Les fichiers sont `mmap`'d avant le `fork()`, donc les
enfants héritent les mappings → **zéro copie de données** dans les messages.

**Barbier** : `mq_receive()` bloquant = barbier dort
**Philosophes** : Dégénéré — chaque worker écrit dans son propre slot, reduce séquentiel

---

## Slide 10 — Détection d'Anomalies

**9 types détectés** par pattern matching sur les messages :

| Type | Mots-clés | Exemple |
|------|-----------|---------|
| timeout | "timed out", "timeout" | Connection timed out after 30000ms |
| conn_refused | "Connection refused", "Connection reset" | Connection refused to upstream |
| auth_failed | "Authentication failed", "Brute force" | Authentication failed for user root |
| oom | "Out of memory", "OOM killer" | Process killed by OOM killer |
| disk_full | "No space left", "Disk I/O error" | No space left on device |
| segfault | "Segmentation fault", "core dumped" | Segmentation fault (core dumped) |
| svc_unavail | "unavailable", "circuit breaker" | Service unavailable: circuit breaker |
| net_failure | "Network unreachable", "Packet loss" | Network unreachable: no route to host |
| db_failure | "Database connection", "Deadlock" | Database connection pool exhausted |

---

## Slide 11 — Dashboard Web

**Stack** : Flask (Python) + Chart.js + HTML/CSS custom

**Fonctionnalités** :
- Configuration : fichiers, workers (1-64), modes à comparer
- Tableau comparatif : 12 métriques par mode
- 6 graphiques interactifs :
  - Sévérité (donut) — répartition DEBUG/INFO/WARNING/ERROR/CRITICAL
  - Anomalies (barres horizontales) — 9 types
  - Temps d'exécution (barres) — par mode
  - Speedup (barres) — par mode vs. baseline
  - Débit MB/s (barres) — par mode
  - Distribution horaire (ligne) — événements et erreurs sur 24h
- Top 10 erreurs et services impactés

**Architecture Flask** :
```
[Browser] → POST /bench → runner.py → subprocess(bin/thr_pipeline ...)
                                     → parse JSON stdout
                                     → compute speedup = T_seq/T_par
                                     → return JSON → Chart.js renders
```

---

## Slide 12 — Résultats & Analyse

**Observations typiques** (fichier 100 MB, 4 workers) :

| Mode | Temps (ms) | Speedup | Efficacité |
|------|-----------|---------|------------|
| Séquentiel | ~2500 | 1.0× | — |
| Threads | ~700 | ~3.5× | ~0.88 |
| Proc+SHM | ~750 | ~3.3× | ~0.83 |
| Proc+Pipe | ~850 | ~2.9× | ~0.73 |
| Proc+MQ | ~800 | ~3.1× | ~0.78 |

**Analyse** :
- Threads > SHM : pas d'overhead fork, mémoire partagée native
- SHM ≈ Threads : le ring buffer en shm est aussi efficace
- Pipe < MQ < SHM : overhead de copie dans les pipes
- MQ compétitif grâce au mmap (zéro copie des données)
- Saturation au-delà de N = nb cœurs (loi d'Amdahl)
- Efficacité < 1.0 due à la portion séquentielle (lecture I/O initiale)

---

## Slide 13 — Sécurité & Robustesse

- **Race conditions** : Ring buffer avec `count` + memcpy local
- **Deadlock** : Asymétrie pair/impair sur les forks (Philosophes)
- **Famine** : `cond_signal`/`sem_post` réveille un seul worker (équitable)
- **Nettoyage** : `atexit(cleanup)` pour shm_unlink/sem_unlink/mq_unlink
- **Validation entrée** : workers ∈ [1,64], fichier vérifié avant exec
- **Pas de busy-wait** : tous les modes utilisent des primitives bloquantes

---

## Slide 14 — Démo

Voir `docs/demo_script.md` pour le scénario complet (~5 min).

---

## Slide 15 — Conclusion

**Tous les critères du sujet couverts** :
- ✅ Multi-threads et multi-processus configurables (--workers N)
- ✅ Recouvrement I/O-CPU (ring buffer 8 slots)
- ✅ 3 IPC : Pipe, Mémoire Partagée + Sémaphores, Message Queue
- ✅ 3 problèmes classiques : Prod/Cons, Barbier, Philosophes
- ✅ Sémaphores POSIX + Mutex + Cond
- ✅ Benchmarking comparatif avec dashboard interactif
- ✅ Données réalistes (6 types de logs, 9 anomalies)
- ✅ Code modulaire, tests reproductibles

**Extensions possibles** :
- Streaming en temps réel (inotify + tail)
- Corrélation d'incidents (root cause analysis)
- Performance breakdown (CPU vs I/O vs IPC)
- MPI multi-machines, GPU (CUDA)
