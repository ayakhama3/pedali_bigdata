from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame
import json

spark=(SparkSession.builder.appName('Pedali-Graph-50k').master('spark://spark-master:7077')
 .config('spark.sql.shuffle.partitions','8')
 .config('spark.hadoop.fs.s3a.endpoint','http://minio:9000').config('spark.hadoop.fs.s3a.access.key','minioadmin').config('spark.hadoop.fs.s3a.secret.key','minioadmin123').config('spark.hadoop.fs.s3a.path.style.access','true').config('spark.hadoop.fs.s3a.impl','org.apache.hadoop.fs.s3a.S3AFileSystem').getOrCreate())
spark.sparkContext.setLogLevel('WARN')
events=spark.read.json('s3a://lake/bronze/history/trips_history.jsonl').cache()
event_count=events.count()
ended=events.filter((F.col('status')=='ENDED')&F.col('start_station').isNotNull()&F.col('end_station').isNotNull()).cache()
stations=spark.read.json('s3a://lake/bronze/reference/stations.json')
vertices=stations.select(F.col('station_id').alias('id'),'city','zone_type','capacity').dropDuplicates(['id'])
period=F.when((F.hour('event_time')>=6)&(F.hour('event_time')<10),'matin').when((F.hour('event_time')>=16)&(F.hour('event_time')<20),'soir').otherwise('journee')
all_edges=ended.withColumn('period',period).groupBy(F.col('start_station').alias('src'),F.col('end_station').alias('dst'),'city','period').agg(F.count('*').alias('trips'),F.avg('duration_s').alias('avg_duration_s'),F.avg('distance_km').alias('avg_distance_km'))
loops=all_edges.filter(F.col('src')==F.col('dst'))
edges=all_edges.filter(F.col('src')!=F.col('dst')).join(vertices.select(F.col('id').alias('src')).distinct(),'src').join(vertices.select(F.col('id').alias('dst')).distinct(),'dst').cache()
g=GraphFrame(vertices,edges)
forward=edges.select(F.col('src').alias('a'),F.col('dst').alias('b'),F.col('trips').alias('out_trips'))
reverse=edges.select(F.col('src').alias('b'),F.col('dst').alias('a'),F.col('trips').alias('back_trips'))
roundtrips=forward.join(reverse,['a','b']).filter(F.col('a')<F.col('b'))
tour=edges.filter(F.col('src').isin('S-MAR-002','S-MAR-004','S-MAR-005') & F.col('dst').isin('S-MAR-002','S-MAR-004','S-MAR-005')).select('src','dst','trips').collect()
tour_pairs={(r['src'],r['dst']) for r in tour}
cycles_count=int(all((a,b) in tour_pairs for a,b in [('S-MAR-002','S-MAR-004'),('S-MAR-004','S-MAR-005'),('S-MAR-005','S-MAR-002')]))
out=edges.groupBy(F.col('src').alias('id'),'city','period').agg(F.sum('trips').alias('departures'))
inn=edges.groupBy(F.col('dst').alias('id'),'city','period').agg(F.sum('trips').alias('arrivals'))
periods=edges.select('city','period').distinct()
balance=vertices.join(periods,'city').join(inn,['id','city','period'],'left').join(out,['id','city','period'],'left').fillna(0,subset=['arrivals','departures']).withColumn('net_balance',F.col('arrivals')-F.col('departures')).withColumn('ratio',F.col('net_balance')/F.greatest(F.col('capacity'),F.lit(1))).cache()
pr=g.pageRank(resetProbability=0.15,maxIter=10)
result={'event_count':event_count,'ended_with_stations':ended.count(),'vertices':vertices.count(),'edges':edges.count(),'self_loops':loops.count(),'roundtrips':roundtrips.count(),'tour_edges':len(tour),'tour_cycles':cycles_count,'drain_station':balance.filter(F.col('id')=='S-CAS-074').orderBy('period').select('period','arrivals','departures','net_balance','ratio').collect(),'top_pagerank':pr.vertices.orderBy(F.desc('pagerank')).select('id','pagerank').limit(10).collect(),'recommendations':balance.filter(F.abs('ratio')>=0.25).orderBy(F.desc(F.abs('ratio'))).limit(20).select('id','city','period','arrivals','departures','net_balance','ratio').collect()}
for k,v in list(result.items()):
 if isinstance(v,list): result[k]=[r.asDict(recursive=True) if hasattr(r,'asDict') else r for r in v]
print(json.dumps(result,default=str,ensure_ascii=False,indent=2))
outdir='s3a://lake/gold/graph_analysis/history50k'
vertices.write.mode('overwrite').partitionBy('city').parquet(outdir+'/vertices')
edges.write.mode('overwrite').partitionBy('city','period').parquet(outdir+'/edges')
balance.write.mode('overwrite').partitionBy('city').parquet(outdir+'/balance')
pr.vertices.write.mode('overwrite').partitionBy('city').parquet(outdir+'/pagerank')
roundtrips.write.mode('overwrite').parquet(outdir+'/roundtrips')
spark.createDataFrame([(1,)] if cycles_count else [],['cycle_found']).write.mode('overwrite').parquet(outdir+'/tour_cycles')
open('/tmp/graph50k-results.json','w',encoding='utf-8').write(json.dumps(result,default=str,ensure_ascii=False,indent=2))
spark.stop()
