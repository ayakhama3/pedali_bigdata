from pyspark.sql import SparkSession, functions as F
import json
s=(SparkSession.builder.appName('Pedali-GraphX-GraphFrames-Compare').master('local[2]')
 .config('spark.hadoop.fs.s3a.endpoint','http://minio:9000').config('spark.hadoop.fs.s3a.access.key','minioadmin').config('spark.hadoop.fs.s3a.secret.key','minioadmin123').config('spark.hadoop.fs.s3a.path.style.access','true').config('spark.hadoop.fs.s3a.impl','org.apache.hadoop.fs.s3a.S3AFileSystem').getOrCreate())
gf=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/pagerank_converged').select('id',F.col('pr_gf'))
gx=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/graphx/pagerank').select('id',F.col('pagerank').alias('pr_gx'))
j=gf.join(gx,'id').cache(); n=j.count(); corr=j.stat.corr('pr_gf','pr_gx')
topgf_rows=[r.asDict() for r in j.orderBy(F.desc('pr_gf')).limit(10).collect()]; topgx_rows=[r.asDict() for r in j.orderBy(F.desc('pr_gx')).limit(10).collect()]
topgf=set(r['id'] for r in topgf_rows); topgx=set(r['id'] for r in topgx_rows)
degrees=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/graphx/degrees').select('id','degree').orderBy(F.desc('degree')).limit(10).collect()
ge=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/edges')
gf_out=ge.groupBy(F.col('src').alias('id')).count().select('id',F.col('count').alias('gf_degree'))
gx_out=s.read.parquet('s3a://lake/gold/graph_analysis/history50k/graphx/outDegrees').select('id',F.col('outDegree').alias('gx_degree'))
degree_join=gf_out.join(gx_out,'id').withColumn('abs_diff',F.abs(F.col('gf_degree')-F.col('gx_degree')))
degree_stats=degree_join.agg(F.max('abs_diff').alias('max_abs_difference'),F.sum(F.when(F.col('abs_diff')!=0,1).otherwise(0)).alias('mismatched_vertices')).first().asDict()
out={'common_vertices':n,'pagerank_pearson':corr,'top10_graphframes':topgf_rows,'top10_graphx':topgx_rows,'top10_overlap':len(topgf&topgx),'outdegree_comparison':degree_stats,'top_graphx_degrees':[r.asDict() for r in degrees]}
print(json.dumps(out,ensure_ascii=False,indent=2)); open('/tmp/graph-comparison.json','w').write(json.dumps(out,ensure_ascii=False,indent=2)); s.stop()
