import json

def update(path, fn):
    with open(path, encoding="utf-8") as f:
        notebook = json.load(f)
    fn(notebook)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(notebook, f, ensure_ascii=False, indent=1)

def fix_p4(n):
    cell = n["cells"][3]
    src = "".join(cell["source"])
    marker = "# Attendu : un événement retardé"
    if marker in src and "time.sleep(25)" not in src:
        pos = src.index(marker)
        src = src[:pos] + "# Démonstration bornée : deux micro-batches puis arrêt propre.\nimport time\ntime.sleep(25)\nfor q in (q_console,q_bronze,q_counts): q.stop()\n" + src[pos:]
    cell["source"] = src.splitlines(True)

def fix_p6(n):
    cell = n["cells"][2]
    src = "".join(cell["source"])
    start = src.index("balance=vertices.join(")
    end = src.index("\nbalance.write", start)
    src = src[:start] + "periods=edges.select('city','period').distinct()\nbase=vertices.crossJoin(periods)\nbalance=base.join(inflow,['id','city','period'],'left').join(outflow,['id','city','period'],'left').fillna(0,subset=['arrivals','departures']).withColumn('net_balance',F.col('arrivals')-F.col('departures')).withColumn('net_capacity_ratio',F.col('net_balance')/F.greatest(F.col('capacity'),F.lit(1)))" + src[end:]
    cell["source"] = src.splitlines(True)

update("/home/spark/work/04_partie4_streaming_kafka.ipynb", fix_p4)
update("/home/spark/work/06_partie6_graphframes.ipynb", fix_p6)
print("notebooks fixed")
