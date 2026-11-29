import csv, os, random, subprocess, time

# -- Experiment setup --
PLAN = {24: 5, 50: 5, 100: 5}      # runs per scheduler for each batch size
SEED = 42
COOLDOWN_S = 15                    # pause between runs so machines return to idle
TIMEOUT_S = 3600                   # kill a run that hangs
MAIN_CLASS = {"greedy": "GreedyScheduler", "star": "StarScheduler"}
# ------

os.makedirs("logs", exist_ok=True)
CSV = "runs.csv"
FIELDS = ["sched", "n", "run", "makespan_h", "failed", "returncode"]

# Schedule of experiments
random.seed(SEED)
schedule = []
for n, reps in PLAN.items():
    for r in range(1, reps + 1):
        pair = ["greedy", "star"]
        random.shuffle(pair)
        schedule += [(s, n, r) for s in pair]

# Succesfull runs
done = set()
if os.path.exists(CSV):
    with open(CSV) as f:
        for row in csv.DictReader(f):
            if row["failed"] == "0":
                done.add((row["sched"], int(row["n"]), int(row["run"])))
else:
    with open(CSV, "w", newline="") as f:
        csv.writer(f).writerow(FIELDS)


def run_one(sched, n):
    cmd = ["mvn", "-f", "backend/pom.xml", "-q", "compile", "exec:java",
           f"-Dexec.mainClass={MAIN_CLASS[sched]}", f"-Dexec.args={n}"]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=TIMEOUT_S)
        out, rc = p.stdout + "\n" + p.stderr, p.returncode
    except subprocess.TimeoutExpired as e:
        partial = e.stdout.decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
        out, rc = partial + "\nTIMEOUT", -1
    return out, rc


total = len(schedule)
for i, (sched, n, r) in enumerate(schedule, 1):
    if (sched, n, r) in done:
        continue
    print(f"[{i}/{total}] {sched} n={n} run{r}", flush=True)
    out, rc = run_one(sched, n)

    with open(f"logs/{sched}_{n}_run{r}.txt", "w") as f:
        f.write(out)

    makespan_h, nfailed = "", 1
    for line in out.splitlines():
        if line.startswith("MAKESPAN,"):
            _, s, nn, h, nf = line.strip().split(",")
            makespan_h, nfailed = int(h), int(nf)
    failed = 0 if (makespan_h != "" and nfailed == 0 and rc == 0) else 1

    with open(CSV, "a", newline="") as f:
        csv.writer(f).writerow([sched, n, r, makespan_h, failed, rc])
    print(f"   -> makespan_h={makespan_h} failed={failed}", flush=True)

    time.sleep(COOLDOWN_S)

print("done")