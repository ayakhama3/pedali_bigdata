from pyspark.sql import SparkSession, functions as F
import networkx as nx
import matplotlib.pyplot as plt

spark=(SparkSession.builder.appName('Pedali-Graph-Visualization').master('local[2]')
 .config('spark.hadoop.fs.s3a.endpoint','http://minio:9000').config('spark.hadoop.fs.s3a.access.key','minioadmin').config('spark.hadoop.fs.s3a.secret.key','minioadmin123').config('spark.hadoop.fs.s3a.path.style.access','true').config('spark.hadoop.fs.s3a.impl','org.apache.hadoop.fs.s3a.S3AFileSystem').getOrCreate())
v=spark.read.parquet('s3a://lake/gold/graph_analysis/history50k/pagerank').orderBy(F.desc('pagerank')).limit(80).select('id','city','pagerank').collect()
ids=[r['id'] for r in v]
e=spark.read.parquet('s3a://lake/gold/graph_analysis/history50k/edges').filter(F.col('src').isin(ids)&F.col('dst').isin(ids)).groupBy('src','dst').agg(F.sum('trips').alias('trips')).orderBy(F.desc('trips')).limit(180).collect()
G=nx.DiGraph()
for r in v: G.add_node(r['id'],city=r['city'],rank=float(r['pagerank']))
for r in e: G.add_edge(r['src'],r['dst'],weight=int(r['trips']))
pos=nx.spring_layout(G,seed=42,k=0.75,iterations=100)
cities=sorted({d['city'] for _,d in G.nodes(data=True)})
palette=['#1769aa','#e67e22','#2e8b57','#a23b72']
colors=[palette[cities.index(G.nodes[n]['city'])%len(palette)] for n in G.nodes]
sizes=[90+220*G.nodes[n]['rank']/max(G.nodes[x]['rank'] for x in G.nodes) for n in G.nodes]
widths=[0.3+2.5*G.edges[x]['weight']/max(G.edges[y]['weight'] for y in G.edges) for x in G.edges]
plt.figure(figsize=(15,11),facecolor='white')
nx.draw_networkx_edges(G,pos,alpha=.28,width=widths,arrows=True,arrowsize=7,edge_color='#566573')
nx.draw_networkx_nodes(G,pos,node_size=sizes,node_color=colors,alpha=.88,linewidths=.4,edgecolors='white')
top=sorted(G.nodes,key=lambda n:G.nodes[n]['rank'],reverse=True)[:18]
nx.draw_networkx_labels(G,pos,labels={n:n for n in top},font_size=7,font_color='#17202a')
from matplotlib.lines import Line2D
handles=[Line2D([0],[0],marker='o',color='w',label=c,markerfacecolor=palette[i%len(palette)],markersize=8) for i,c in enumerate(cities)]
plt.legend(handles=handles,title='Ville',loc='lower left',frameon=True)
plt.title('Pedali.ma — réseau des stations depuis 50 000 événements\nTaille des sommets : PageRank | Épaisseur des liens : trajets agrégés',fontsize=14)
plt.axis('off'); plt.tight_layout(); plt.savefig('/home/spark/work/p6_graph_network.png',dpi=180,bbox_inches='tight'); plt.close(); spark.stop()
print('saved p6_graph_network.png nodes=%d edges=%d'%(G.number_of_nodes(),G.number_of_edges()))
