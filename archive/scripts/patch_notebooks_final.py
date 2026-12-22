import json
base='/home/spark/work/'
def patch(name,replacements):
 p=base+name; n=json.load(open(p,encoding='utf-8'))
 for c in n['cells']:
  s=''.join(c.get('source',[]))
  for old,new in replacements: s=s.replace(old,new)
  c['source']=s.splitlines(True)
 json.dump(n,open(p,'w',encoding='utf-8'),ensure_ascii=False,indent=1)
patch('04_partie4_streaming_kafka.ipynb',[(" .master('spark://spark-master:7077')\n"," .master('spark://spark-master:7077')\n .config('spark.sql.shuffle.partitions','8')\n"),("option('startingOffsets','earliest').load()","option('startingOffsets','earliest').option('minPartitions','3').load()")])
patch('05_partie5_pipeline_production.ipynb',[(".config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')",".config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog').config('spark.sql.shuffle.partitions','8')"),("option('startingOffsets','latest').load()","option('startingOffsets','latest').option('minPartitions','3').load()"),("sessions=e.groupBy('user_id',F.session_window('event_time','5 minutes').alias('session')).agg(F.countDistinct('trip_id').alias('trip_count'))","sessions=e.filter(F.col('status')=='ENDED').groupBy('user_id',F.session_window('event_time','5 minutes').alias('session')).agg(F.count('*').alias('trip_count'))")])
patch('06_partie6_graphframes.ipynb',[(".config('spark.jars.packages','io.graphframes:graphframes-spark3_2.12:0.10.0')",".config('spark.jars.packages','io.graphframes:graphframes-spark3_2.12:0.10.0').config('spark.sql.shuffle.partitions','8')")])
print('notebooks tuned and session query fixed')
