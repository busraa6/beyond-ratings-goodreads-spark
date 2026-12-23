# Running on Google Cloud Dataproc

These steps set up a Google Cloud project for the scaling runs. Commands run in **Ubuntu (WSL)**
from the repository root; on a Mac/Linux, any terminal works (install the
[gcloud CLI](https://cloud.google.com/sdk/docs/install) first).

## A. Account (browser, once)
1. Open <https://cloud.google.com/free> → **Get started for free**, with a Google account that has **never used the
   free trial** (each person and card only once). A personal Gmail is safer than the ITU account, which may have
   organisation restrictions.
2. Enter the country and a card. The card is for identity verification only: the trial is **$300 for 90 days** and
   nothing is charged unless you upgrade to a paid account yourself.
3. In the console, create a project (e.g. `bda-goodreads`) and note its **Project ID**.
4. **Billing → Budgets & alerts**: create a budget (e.g. $100) with e-mail alerts at 50 / 90 / 100 %.
5. Optional: **IAM & Admin → IAM → Grant access**: add teammates' Google accounts as *Editor* so they can run jobs too.

Free-trial limits: no GPUs and **no quota increase requests**. Upgrading to a paid billing account removes this and
keeps the remaining credit (you pay only beyond it).

## B. Connect the terminal (once)
```bash
gcloud auth login                 # opens a link: sign in with the account from step A
```
Edit `cluster/gcp_config.sh`: set `PROJECT` to the Project ID and `BUCKET` to a new, globally unique name, e.g.
`gs://bda-goodreads-<project-id>`. Then:
```bash
bash cluster/gcp_setup.sh             # APIs, private bucket, cluster permissions, prints the quotas
```
A 7-worker cluster (`n2-standard-4`, the largest we used) needs **32 CPUs, 32 N2 CPUs and 8 in-use IP addresses**
in `europe-west1`. If the quota is lower, either use fewer workers (24 CPUs → 5 workers) or upgrade the account.

## C. Data into the bucket (once, about 1.5 h, ~$1)
The cluster downloads the data itself; uploading 12 GB from a laptop would take hours.
```bash
bash cluster/dataproc.sh create 0                                                   # one cheap node
bash cluster/dataproc.sh submit 0 00_fetch_raw.py --raw-root "$(. cluster/gcp_config.sh; echo $BUCKET)/raw"       # ~10 min
bash cluster/dataproc.sh submit 0 01_convert_to_parquet.py --raw-root "$(. cluster/gcp_config.sh; echo $BUCKET)/raw"  # ~1 h
bash cluster/dataproc.sh delete 0
```
The splits (`04_split_and_popularity.py --pct 10/25/50/100`) are built at the start of the first scaling campaign.

One ALS run on 4 workers, then delete the cluster:
```bash
bash cluster/dataproc.sh create 4
bash cluster/dataproc.sh submit 4 05_als.py --pct 10 --blocks 16
bash cluster/dataproc.sh delete 4
```
The scripts of our own scaling runs are in [`campaigns/`](campaigns).

## Rules
- One cluster at a time (quota). Every cluster deletes itself after 20 min idle (`--max-idle`) and after a few
  hours in any case (`--max-age`), but always run `bash cluster/dataproc.sh delete <workers>` when a job ends.
- Trust a cluster number only if its metric line says `dataproc-<N>w-...` (a YARN run), never `masteronly`.
- Rough cost: an `n2-standard-4` node is about $0.19/h plus $0.04/h Dataproc fee (US list price; Europe is a bit
  higher), so a 7-worker cluster costs roughly $2/h.
