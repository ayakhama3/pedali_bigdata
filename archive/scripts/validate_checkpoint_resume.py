import json,time
from kafka import KafkaProducer
from pyspark.sql import SparkSession,functions as F
s=(SparkSession.builder.appName('Pedali-Checkpoint-Resume-Probe').master('spark://spark-master:7077').config('spark.cores.max','2').config('spark.sql.shuffle.partitions','2').config('spark.hadoop.fs.s3a.endpoint','http://minio:9000').config('spark.hadoop.fs.s3a.access.key','minioadmin').config('spark.hadoop.fs.s3a.secret.key','minioadmin123').config('spark.hadoop.fs.s3a.path.style.access','true').config('spark.hadoop.fs.s3a.impl','org.apache.hadoop.fs.s3a.S3AFileSystem').getOrCreate())
s.sparkContext.setLogLevel('ERROR')
topic='j2_resume_probe'; path='s3a://lake/bronze/resume_probe/'; cp='s3a://lake/checkpoints/resume_probe/'
producer=KafkaProducer(bootstrap_servers='kafka:9092',acks='all',value_serializer=lambda x:json.dumps(x).encode())
def launch_round(round_no):
 q=(s.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:9092').option('subscribe',topic).option('startingOffsets','earliest').option('minPartitions','1').load().select(F.col('value').cast('string').alias('payload'))
   .writeStream.format('json').outputMode('append').option('path',path).option('checkpointLocation',cp).trigger(processingTime='1 second').start())
 time.sleep(3)
 for i in range(20): producer.send(topic,{'trip_id':f'RESUME-{round_no}-{i:02d}','status':'ENDED','round':round_no})
 producer.flush(); q.processAllAvailable(); q.stop()
 print('ROUND',round_no,'committed')
launch_round(1)
first=s.read.json(path).count(); print('AFTER_FIRST',first)
launch_round(2)
allrows=s.read.json(path); total=allrows.count(); unique=allrows.select('payload').distinct().count()
print('AFTER_RESUME',total,'UNIQUE',unique,'NEW_ROUND',allrows.filter(F.get_json_object('payload','$.round')=='2').count())
assert first==20 and total==40 and unique==40
open('/tmp/checkpoint-resume.json','w').write(json.dumps({'first_run_rows':first,'after_restart_rows':total,'unique_rows':unique,'second_run_rows':total-first},indent=2))
producer.close();s.stop()
