from pyspark.sql import SparkSession,functions as F
from graphframes import GraphFrame
import json
s=(SparkSession.builder.appName('Pedali-Compare-Converged-PageRank').master('spark://spark-master:7077').config('spark.sql.shuffle.partitions','8').config('spark.hadoop.fs.s3a.endpoint','http://minio:9000').config('spark.hadoop.fs.s3a.access.key','minioadmin').config('spark.hadoop.fs.s3a.secret.key','minioadmin123').config('spark.hadoop.fs.s3a.path.style.access','true').config('spark.hadoop.fs.s3a.impl','org.apache.hadoop.fs.s3a.S3AFileSystem').getOrCreate())
v=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/vertices')
e=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/edges')
pr=GraphFrame(v,e).pageRank(resetProbability=0.15,tol=0.0001).vertices.select('id','city',F.col('pagerank').alias('pr_gf'))
gx=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/graphx/pagerank').select('id',F.col('pagerank').alias('pr_gx'))
j=pr.join(gx,'id').cache(); n=j.count(); corr=j.stat.corr('pr_gf','pr_gx')
a=[r['id'] for r in j.orderBy(F.desc('pr_gf')).limit(10).collect()]; b=[r['id'] for r in j.orderBy(F.desc('pr_gx')).limit(10).collect()]
out={'vertices':n,'pagerank_pearson':corr,'top10_graphframes':a,'top10_graphx':b,'top10_overlap':len(set(a)&set(b))}
print(json.dumps(out,ensure_ascii=False,indent=2)); pr.write.mode('overwrite').partitionBy('city').parquet('s3a://lake/gold/graph_analysis/history50k/pagerank_converged'); open('/tmp/graph-converged-comparison.json','w').write(json.dumps(out,ensure_ascii=False,indent=2)); s.stop()
