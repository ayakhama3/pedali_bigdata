import json
p='/home/spark/work/04_partie4_streaming_kafka.ipynb'
n=json.load(open(p,encoding='utf-8'))
for c in n['cells']:
 s=''.join(c.get('source',[]))
 s=s.replace("option('startingOffsets','latest')", "option('startingOffsets','earliest')")
 s=s.replace('p4_console\'','p4_console_v2\'').replace('p4_bronze\'','p4_bronze_v2\'').replace('p4_counts\'','p4_counts_v2\'')
 s=s.replace('time.sleep(25)','time.sleep(45)')
 c['source']=s.splitlines(True)
json.dump(n,open(p,'w',encoding='utf-8'),ensure_ascii=False,indent=1)
print('Partie 4 set to earliest with fresh checkpoints and 45s demo')
