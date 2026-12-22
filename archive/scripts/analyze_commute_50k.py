from pyspark.sql import SparkSession,functions as F
import json
s=(SparkSession.builder.appName('Pedali-Commuter-Check').master('local[2]').config('spark.hadoop.fs.s3a.endpoint','http://minio:9000').config('spark.hadoop.fs.s3a.access.key','minioadmin').config('spark.hadoop.fs.s3a.secret.key','minioadmin123').config('spark.hadoop.fs.s3a.path.style.access','true').config('spark.hadoop.fs.s3a.impl','org.apache.hadoop.fs.s3a.S3AFileSystem').getOrCreate())
e=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/edges')
v=s.read.json('s3a://lake/bronze/reference/stations.json').select(F.col('station_id').alias('id'),F.lower('zone_type').alias('zone'))
src=v.select(F.col('id').alias('src'),F.col('zone').alias('src_zone')); dst=v.select(F.col('id').alias('dst'),F.col('zone').alias('dst_zone'))
x=e.join(src,'src').join(dst,'dst')
comm=x.filter(F.col('src_zone').rlike('resident')&F.col('dst_zone').rlike('affair|business|centre|centre-affaires')).groupBy('period').agg(F.sum('trips').alias('res_to_business'))
rev=x.filter(F.col('src_zone').rlike('affair|business|centre|centre-affaires')&F.col('dst_zone').rlike('resident')).groupBy('period').agg(F.sum('trips').alias('business_to_res'))
out=comm.join(rev,'period','full').fillna(0).orderBy('period').collect()
d=[r.asDict() for r in out]; print(json.dumps(d,ensure_ascii=False,indent=2)); open('/tmp/commute50k.json','w').write(json.dumps(d,ensure_ascii=False,indent=2)); s.stop()
